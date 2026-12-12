import os
import certifi
import logging
import time

from collections import deque
from threading import Thread
from typing import Callable, Dict, List

from confluent_kafka import Consumer, Message

from uk_train_tracker.constants import DARWIN_KAFKA


class SharedKafkaConsumer:
    """
    A single Kafka consumer/connection that can be subscribed to multiple Rail
    Data Marketplace topics at once (e.g. Darwin + Allocation/Consist).

    Trackers that would otherwise each open their own ``confluent_kafka.Consumer``
    can instead register a per-topic handler here, so several trackers can run
    in parallel while sharing one underlying connection/consumer group. This
    is required by feeds that only permit a single active consumer connection
    per account.

    Handlers are called from the polling thread with the raw ``Message``, so
    they should do minimal work (e.g. decode + push onto their own processing
    queue) rather than block.

    Reuses the same SASL credentials as ``DarwinTracker`` (Rail Data
    Marketplace Kafka accounts share one set of credentials across topics),
    so no extra environment variables are needed beyond the existing
    ``DARWIN_KAFKA_GROUP_ID``/``DARWIN_KAFKA_SASL_USERNAME``/``DARWIN_KAFKA_SASL_PASSWORD``.
    """

    def __init__(self, topics: List[str]):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._topics = topics
        self._handlers: Dict[str, Callable[[Message], None]] = {}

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
            topics,
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )

        self._running = True
        self._latencies = deque(maxlen=100)
        self._last_log_time = time.time()
        self._log_interval = 10

        self._consumer_thread = Thread(name="Shared Kafka Feed", target=self._do_update)
        self._consumer_thread.start()

    def register_handler(self, topic: str, handler: Callable[[Message], None]):
        """Register a callback invoked for every message received on ``topic``."""
        if topic not in self._topics:
            raise ValueError(
                f"Topic {topic} was not subscribed to by this SharedKafkaConsumer "
                f"(subscribed: {self._topics})"
            )
        self._handlers[topic] = handler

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

                handler = self._handlers.get(msg.topic())
                if handler is None:
                    self._logger.debug(
                        f"No handler registered for topic {msg.topic()}, dropping message."
                    )
                else:
                    handler(msg)

                duration = time.perf_counter() - loop_start
                self._latencies.append(duration)
                self._report_stats()
        except Exception as e:
            self._logger.exception(e)
        finally:
            self._consumer.close()

    def _report_stats(self):
        now = time.time()
        if now - self._last_log_time > self._log_interval and self._latencies:
            avg_latency = sum(self._latencies) / len(self._latencies)
            max_latency = max(self._latencies)

            self._logger.debug(
                f"[Stats] Loop: {avg_latency*1000:.2f}ms | Buffer: {len(self._latencies)}"
            )
            self._last_log_time = now

            if max_latency > (DARWIN_KAFKA.MAX_POLL_INTERVAL_MS / 1000):
                self._logger.error("Processing time exceeds Kafka timeout!")

    def _on_assign(self, consumer, partitions):
        self._last_log_time = time.time()
        self._logger.info(f"!!! SUCCESS: Assigned to {partitions}")

    def _on_revoke(self, consumer, partitions):
        self._logger.info(f"!!! LOST: Partitions revoked: {partitions}")

    def teardown(self):
        self._logger.info("Shutting down SharedKafkaConsumer...")
        self._running = False
        self._consumer_thread.join(timeout=5)
        self._logger.info("Shared Kafka feed torn down successfully")
