import os
import certifi
import json
import logging
import time
import xmltodict

from collections import deque
from queue import Queue, Empty, Full
from threading import Thread
from typing import Callable, Optional
from datetime import datetime

from confluent_kafka import Consumer

from uk_train_tracker.service_info import Service, Station
from uk_train_tracker.unit_info import UnitGroup, Unit
from uk_train_tracker.constants import ALLOC_CONSIST_KAFKA
from uk_train_tracker.feed_source import FeedSource
from uk_train_tracker.processing_stats import ProcessingStats
from uk_train_tracker.darwin_types import ensure_list
from uk_train_tracker.allocation_consist_types import (
    ScheduleFormation,
    UnitAllocation,
    Coach,
    ToiletType,
    FormationSource,
    UID,
)

namespaces = {"http://www.era.europa.eu/schemes/TAFTSI/5.3": None}


class AllocationConsistTracker:
    def __init__(
        self,
        units: UnitGroup,
        unit_detected_callback: Callable[[Unit, ScheduleFormation], None] = (
            lambda _unit, _formation: None
        ),
        feed: Optional[FeedSource] = None,
        formation_callback: Optional[Callable[[ScheduleFormation], None]] = None,
    ):
        """
        If ``feed`` is provided, this tracker registers itself with the
        given ``SharedKafkaConsumer`` instead of opening its own Kafka
        connection, allowing it to run alongside other trackers (e.g.
        ``DarwinTracker``) on a single shared consumer/connection.

        ``unit_detected_callback`` only fires for units already present in
        ``units`` (the sheet-managed watchlist). ``formation_callback``, if
        given, is called for *every* parsed formation regardless of whether
        any of its units are being watched - useful for consumers that want
        to look formations up by service UID instead (e.g. the pub crawl
        bot enriching a departure alert with consist info).
        """
        self._logger = logging.getLogger(self.__class__.__name__)
        self._units = units
        self._feed = feed
        self._formation_callback = formation_callback

        self._running = True
        self._process_queue = Queue(maxsize=10000)

        self._latencies = deque(maxlen=100)
        self._last_log_time = time.time()
        self._log_interval = 10
        self._stats = ProcessingStats(self._logger, "Alloc", self._process_queue)

        self._unit_detected_callback = unit_detected_callback

        self._process_thread = Thread(
            name="Alloc Message Processing", target=self._do_process
        )

        if self._feed is not None:
            self._consumer = None
            self._consumer_thread = None
            self._feed.register_handler(
                ALLOC_CONSIST_KAFKA.TOPIC_NAME, self._handle_message
            )
        else:
            kafka_config = {
                "bootstrap.servers": ALLOC_CONSIST_KAFKA.BOOTSTRAP_SERVER,
                "group.id": os.environ.get("ALLOC_CONSIST_KAFKA_GROUP_ID"),
                "security.protocol": ALLOC_CONSIST_KAFKA.SECURITY_PROTOCOL,
                "sasl.mechanism": ALLOC_CONSIST_KAFKA.SASL_MECHANISM,
                "sasl.username": os.environ.get("ALLOC_CONSIST_KAFKA_SASL_USERNAME"),
                "sasl.password": os.environ.get("ALLOC_CONSIST_KAFKA_SASL_PASSWORD"),
                "ssl.ca.location": certifi.where(),
                "auto.offset.reset": ALLOC_CONSIST_KAFKA.AUTO_OFFSET_RESET,
                "max.poll.interval.ms": ALLOC_CONSIST_KAFKA.MAX_POLL_INTERVAL_MS,
                "enable.auto.commit": True,
            }

            self._consumer = Consumer(kafka_config)
            self._consumer.subscribe(
                [ALLOC_CONSIST_KAFKA.TOPIC_NAME],
                on_assign=self._on_assign,
                on_revoke=self._on_revoke,
            )
            self._consumer_thread = Thread(name="Kafka Alloc", target=self._do_update)
            self._consumer_thread.start()

        self._process_thread.start()

    def _handle_message(self, msg):
        """Decode a raw Alloc/Consist Kafka message and enqueue it for processing."""
        xml_str = msg.value().decode("utf-8")

        if xml_str and "PassengerTrainConsistMessage" in xml_str:
            try:
                self._process_queue.put(xml_str, timeout=0.05)
            except Full:
                self._logger.error("Process Queue is FULL.")

    def _do_update(self):
        try:
            while self._running:
                msg = self._consumer.poll(0.1)
                if msg is None:
                    continue
                if msg.error():
                    self._logger.error(msg.error())
                    continue

                _, ts_value = msg.timestamp()
                if ts_value > 0:
                    msg_age = (time.time() * 1000) - ts_value
                    if msg_age > (ALLOC_CONSIST_KAFKA.MAX_MESSAGE_AGE_S * 1000):
                        self._logger.debug(
                            f"Skipping stale message: {msg_age/1000:.1f}s old"
                        )
                        continue

                loop_start = time.perf_counter()

                self._handle_message(msg)

                duration = time.perf_counter() - loop_start
                self._latencies.append(duration)
                self._report_stats()
        except Exception as e:
            self._logger.exception(e)
        finally:
            self._consumer.close()

    def _do_process(self):
        while self._running:
            try:
                xml_str = self._process_queue.get(timeout=1.0)
                started = time.perf_counter()
                callback_secs = 0.0
                try:
                    data_dict = xmltodict.parse(
                        xml_str, process_namespaces=True, namespaces=namespaces
                    )

                    msg = data_dict.get("PassengerTrainConsistMessage")
                    if not msg:
                        continue

                    # Core element seems to be the format 5R13G7249408, which seems to correspond to a UID of G72494
                    ids = msg.get("TrainOperationalIdentification", {}).get(
                        "TransportOperationalIdentifiers"
                    )
                    uids = []
                    for identifier in ensure_list(ids):
                        core = identifier.get("Core")
                        if core:
                            uid = core[4:10]
                            if uid not in uids:
                                uids.append(uid)
                    if not uids:
                        continue

                    if len(uids) > 1:
                        self._logger.warning(
                            f"Found multiple UIDs for a service, assuming first: {uids}"
                        )
                    formation = ScheduleFormation(uid=UID(uids[0]), units=[])

                    # 3. Parse Allocations into UnitAllocation objects
                    allocations = msg.get("Allocation", [])
                    allocations = ensure_list(allocations)
                    detected_units = {}
                    for alloc in allocations:
                        rg = alloc.get("ResourceGroup")
                        if rg is not None:
                            unit_id = rg.get("ResourceGroupId")

                            # Create the UnitAllocation instance
                            unit_alloc = UnitAllocation(unit_id=unit_id, coaches=[])

                            formation.units.append(unit_alloc)

                            start_dict = (
                                alloc.get("AllocationOriginLocation", {})
                                .get("LocationSubsidiaryIdentification", {})
                                .get("LocationSubsidiaryCode")
                            )
                            if start_dict:
                                tiploc = start_dict.get("#text")
                                if start_dict.get("@LocationSubsidiaryTypeCode") != "0":
                                    self._logger.warning(
                                        f"Unknown station type {start_dict.get('@LocationSubsidiaryTypeCode')}. Data was {tiploc}"
                                    )
                                formation.start_tpl = tiploc
                                unit_alloc.start_tpl = tiploc

                            dest_dict = (
                                alloc.get("AllocationDestinationLocation", {})
                                .get("LocationSubsidiaryIdentification", {})
                                .get("LocationSubsidiaryCode")
                            )
                            if dest_dict:
                                tiploc = dest_dict.get("#text")
                                if dest_dict.get("@LocationSubsidiaryTypeCode") != "0":
                                    self._logger.warning(
                                        f"Unknown station type {dest_dict.get('@LocationSubsidiaryTypeCode')}. Data was {tiploc}"
                                    )
                                formation.dest_tpl = tiploc
                                unit_alloc.dest_tpl = tiploc

                            dt = alloc.get("AllocationOriginDateTime")
                            if dt:
                                formation.dt = datetime.fromisoformat(dt)
                                unit_alloc.dt = formation.dt

                            # 4. Collect tracked units for updates after the full formation is parsed
                            unit = self._units.get_unit_by_id(unit_id)
                            if unit:
                                detected_units[unit_id] = unit

                    callback_started = time.perf_counter()
                    if detected_units:
                        formation.get_service()
                        for unit in detected_units.values():
                            unit.add_allocation(formation)
                            self._unit_detected_callback(unit, formation)

                    if self._formation_callback is not None:
                        self._formation_callback(formation)
                    callback_secs = time.perf_counter() - callback_started

                except Exception as e:
                    self._logger.exception(e)
                finally:
                    total = time.perf_counter() - started
                    self._stats.record(
                        total, parse=total - callback_secs, callbacks=callback_secs
                    )
                    self._process_queue.task_done()
            except Empty:
                pass
            self._stats.maybe_log()

    def _report_stats(self):
        now = time.time()
        if now - self._last_log_time > self._log_interval and self._latencies:
            avg_latency = sum(self._latencies) / len(self._latencies)
            max_latency = max(self._latencies)
            q_size = self._process_queue.qsize()

            self._logger.debug(
                f"[Stats] Loop: {avg_latency*1000:.2f}ms | Queue Size: {q_size} | "
                f"Buffer: {len(self._latencies)}"
            )

            # MONITORING: Warn if queue is getting large (50% of maxsize)
            if q_size > (self._process_queue.maxsize * 0.5):
                self._logger.warning(
                    f"WARNING: Process Queue is filling up! ({q_size} messages)"
                )

            self._last_log_time = now

            if max_latency > (ALLOC_CONSIST_KAFKA.MAX_POLL_INTERVAL_MS / 1000):
                self._logger.error("Processing time exceeds Kafka timeout!")

    def _on_assign(self, consumer, partitions):
        self._last_log_time = time.time()
        self._logger.info(f"!!! SUCCESS: Assigned to {partitions}")

    def _on_revoke(self, consumer, partitions):
        self._logger.info(f"!!! LOST: Partitions revoked: {partitions}")

    def teardown(self):
        self._logger.info("Shutting down AllocationConsistTracker...")
        self._running = False
        if self._consumer_thread is not None:
            self._consumer_thread.join(timeout=5)
        self._process_thread.join(timeout=5)
        self._logger.info("Kafka torn down successfully")
