import os
import certifi
import json
import logging
import time

from collections import deque
from queue import Queue, Empty, Full
from threading import Thread
from typing import Callable, Optional

from confluent_kafka import Consumer

from uk_train_tracker.service_info import Service, ServiceGroup
from uk_train_tracker.constants import DARWIN_KAFKA
from uk_train_tracker.darwin_schedules import DARWIN_SCHEDULES
from uk_train_tracker.feed_source import FeedSource
from uk_train_tracker.processing_stats import ProcessingStats
from uk_train_tracker.darwin_types import (
    Schedule,
    TrainStatus,
    PassengerLocationType,
    ensure_list,
)

# A given processing error is logged in full (traceback + raw message) at
# most once per this many seconds; repeats in between are only counted.
ERROR_LOG_INTERVAL_S = 600


class DarwinTracker:
    def __init__(
        self,
        services: ServiceGroup,
        time_change_callback: Callable[[Service], None] = lambda x: x,
        cancel_callback: Callable[[Service], None] = lambda x: x,
        departed_callback: Callable[[Service], None] = lambda x: x,
        arrived_callback: Callable[[Service], None] = lambda x: x,
        feed: Optional[FeedSource] = None,
    ):
        """
        If ``feed`` is provided, this tracker registers itself with the
        given ``SharedKafkaConsumer`` instead of opening its own Kafka
        connection, allowing it to run alongside other trackers (e.g.
        ``AllocationConsistTracker``) on a single shared consumer/connection.
        """
        self._logger = logging.getLogger(self.__class__.__name__)
        self._services = services
        self._feed = feed

        self._running = True
        self._process_queue = Queue(maxsize=10000)

        self._latencies = deque(maxlen=100)
        # error key -> (time last logged, repeats suppressed since)
        self._process_errors = {}
        self._last_log_time = time.time()
        self._log_interval = 10
        self._stats = ProcessingStats(self._logger, "Darwin", self._process_queue)

        self._time_change_callback = time_change_callback
        self._cancel_callback = cancel_callback
        self._departed_callback = departed_callback
        self._arrived_callback = arrived_callback

        self._process_thread = Thread(
            name="Darwin Message Processing", target=self._do_process
        )

        if self._feed is not None:
            self._consumer = None
            self._consumer_thread = None
            self._feed.register_handler(DARWIN_KAFKA.TOPIC_NAME, self._handle_message)
        else:
            kafka_config = {
                "bootstrap.servers": DARWIN_KAFKA.BOOTSTRAP_SERVER,
                "group.id": os.environ.get("DARWIN_KAFKA_GROUP_ID"),
                "security.protocol": DARWIN_KAFKA.SECURITY_PROTOCOL,
                "sasl.mechanism": DARWIN_KAFKA.SASL_MECHANISM,
                "sasl.username": os.environ.get("DARWIN_KAFKA_SASL_USERNAME"),
                "sasl.password": os.environ.get("DARWIN_KAFKA_SASL_PASSWORD"),
                "ssl.ca.location": certifi.where(),
                "auto.offset.reset": DARWIN_KAFKA.AUTO_OFFSET_RESET,
                "max.poll.interval.ms": DARWIN_KAFKA.MAX_POLL_INTERVAL_MS,
                "enable.auto.commit": True,
            }

            self._consumer = Consumer(kafka_config)
            self._consumer.subscribe(
                [DARWIN_KAFKA.TOPIC_NAME],
                on_assign=self._on_assign,
                on_revoke=self._on_revoke,
            )
            self._consumer_thread = Thread(name="Kafka", target=self._do_update)
            self._consumer_thread.start()

        self._process_thread.start()

    def _log_process_error(self, e: Exception, uR):
        """Logs a processing error with its traceback and the raw message,
        but only once per ``ERROR_LOG_INTERVAL_S`` for the same error, so a
        systematic failure can't flood the logs (or the debug WhatsApp)."""
        key = f"{type(e).__name__}: {e}"
        now = time.time()
        errors = self._process_errors
        last_logged, suppressed = errors.get(key, (0.0, 0))
        if now - last_logged < ERROR_LOG_INTERVAL_S:
            errors[key] = (last_logged, suppressed + 1)
            return
        errors[key] = (now, 0)
        raw = json.dumps(uR, default=str)
        if len(raw) > 2000:
            raw = raw[:2000] + "...[truncated]"
        repeats = f" ({suppressed} more since last report)" if suppressed else ""
        self._logger.exception(
            f"Error processing Darwin message: {key}{repeats}. "
            f"Further repeats suppressed for {ERROR_LOG_INTERVAL_S // 60} min. "
            f"Message: {raw}"
        )

    def _handle_message(self, msg):
        """Decode a raw Darwin Kafka message and enqueue it for processing."""
        envelope = json.loads(msg.value().decode("utf-8"))
        payload = json.loads(envelope.get("bytes", "{}"))
        uR = payload.get("uR", {})

        if any(k in uR for k in ("schedule", "trainAlert", "TS")):
            try:
                self._process_queue.put(uR, timeout=0.05)
            except Full:
                self._logger.error("Process Queue is FULL. Dropping message")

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
                    if msg_age > (DARWIN_KAFKA.MAX_MESSAGE_AGE_S * 1000):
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
                # Use a timeout so the thread periodically checks self._running
                uR = self._process_queue.get(timeout=1.0)
                started = time.perf_counter()

                try:
                    self._remember_schedules(uR)
                    for raw_sched in ensure_list(uR.get("schedule")):
                        with self._services.lock:
                            target_services = self._services.get_services_by_rid(
                                raw_sched.get("rid")
                            )
                            # Only parse schedules for services we track:
                            # parsing looks up every location's station.
                            if not target_services:
                                continue
                            sched = Schedule.from_dict(raw_sched)
                            for target_service in target_services:
                                target_service.last_darwin_update = time.time()
                                self._update_service_with_schedule(
                                    target_service, sched
                                )
                    # TODO: Handle alerts (trainAlert)

                    # One message can carry a single TS or a list of them.
                    for ts in ensure_list(uR.get("TS")):
                        with self._services.lock:
                            target_services = self._services.get_services_by_rid(
                                ts.get("rid")
                            )
                            # Only parse statuses for services we track.
                            if not target_services:
                                continue
                            status = TrainStatus.from_dict(ts)
                            for target_service in target_services:
                                target_service.last_darwin_update = time.time()
                                self._update_service_with_status(target_service, status)
                except Exception as e:
                    self._log_process_error(e, uR)
                finally:
                    self._stats.record(time.perf_counter() - started)
                    self._process_queue.task_done()

            except Empty:
                pass  # Just a timeout, loop again and check self._running
            self._stats.maybe_log()

    def _remember_schedules(self, uR):
        """Saves every schedule, tracked or not, for matching services added
        later. A failure mustn't stop live updates being processed."""
        try:
            for raw_sched in ensure_list(uR.get("schedule")):
                DARWIN_SCHEDULES.record(raw_sched)
        except Exception as e:
            self._log_process_error(e, uR)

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

            if max_latency > (DARWIN_KAFKA.MAX_POLL_INTERVAL_MS / 1000):
                self._logger.error("Processing time exceeds Kafka timeout!")

    def _update_service_with_schedule(self, service: Service, schedule: Schedule):
        def check_locations(loc: PassengerLocationType):
            if loc.station in (service.start, service.dest):
                if loc.can:
                    # One of start or dest has been cancelled, so we mark service as cancelled
                    return True
            return False

        if schedule.deleted:
            service.deleted = True

        for loc in (
            schedule.origin + schedule.intermediate_points + schedule.destination
        ):
            cancelled = check_locations(loc)
            if cancelled:
                service.cancelled = True
                service.cancel_reason = schedule.cancel_reason
                self._cancel_callback(service)

        if schedule.diverted_reason is not None:
            service.diverted_reason = schedule.diverted_reason

    def _update_service_with_status(self, service: Service, status: TrainStatus):
        for loc in status.location:
            if loc.station == service.start and not service.departed:
                if loc.dep is not None:
                    # Departure data
                    if loc.late_reason:
                        service.late_reason = loc.late_reason
                    if loc.dep.at is not None:
                        service.departed = True
                        service.estimated_dep = loc.dep.at
                        self._departed_callback(service)
                    if loc.dep.et is not None:
                        if loc.dep.et != service.estimated_dep:
                            service.estimated_dep = loc.dep.et
                            self._time_change_callback(service)

                if loc.plat is not None:
                    service.platform = loc.plat
            if loc.station == service.dest and not service.arrived:
                if loc.arr is not None:
                    # Arrival data
                    if loc.arr.at is not None:
                        service.arrived = True
                        self._arrived_callback(service)

    def _on_assign(self, consumer, partitions):
        self._last_log_time = time.time()
        self._logger.info(f"!!! SUCCESS: Assigned to {partitions}")

    def _on_revoke(self, consumer, partitions):
        self._logger.info(f"!!! LOST: Partitions revoked: {partitions}")

    def teardown(self):
        self._logger.info("Shutting down DarwinTracker...")
        self._running = False
        if self._consumer_thread is not None:
            self._consumer_thread.join(timeout=5)
        self._process_thread.join(timeout=5)
        self._logger.info("Kafka torn down successfully")
