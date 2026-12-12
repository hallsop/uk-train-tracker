"""
Client for ``uk_train_tracker.kafka_relay``: receives the shared Kafka feed
over a plain TCP connection instead of connecting to Kafka directly.

``RelayFeedConsumer`` exposes the same ``register_handler(topic, handler)``
interface as ``SharedKafkaConsumer``, so it's a drop-in ``feed=`` for
``DarwinTracker``/``AllocationConsistTracker`` — this lets each tracker run
as a fully independent process/container while still only ever opening one
real Kafka connection (owned by the relay).
"""

import json
import logging
import socket
import struct
import threading
import time
from typing import Callable, Dict

from uk_train_tracker.relay_protocol import HEADER_FMT, HEADER_SIZE


class _RelayedMessage:
    """Minimal stand-in for confluent_kafka.Message, exposing just .value()."""

    def __init__(self, value: bytes):
        self._value = value

    def value(self) -> bytes:
        return self._value


class RelayFeedConsumer:
    def __init__(self, host: str, port: int, reconnect_delay: float = 5.0):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._host = host
        self._port = port
        self._reconnect_delay = reconnect_delay
        self._handlers: Dict[str, Callable] = {}

        self._running = True
        self._thread = threading.Thread(name="Relay Feed Client", target=self._run)
        self._thread.start()

    def register_handler(self, topic: str, handler: Callable):
        self._handlers[topic] = handler

    def _run(self):
        while self._running:
            try:
                self._connect_and_consume()
            except (OSError, ConnectionError) as e:
                if self._running:
                    self._logger.warning(
                        f"Relay connection lost ({e}), reconnecting in {self._reconnect_delay}s"
                    )
                    time.sleep(self._reconnect_delay)

    def _connect_and_consume(self):
        with socket.create_connection((self._host, self._port), timeout=10) as sock:
            sock.settimeout(1.0)
            self._logger.info(f"Connected to Kafka relay at {self._host}:{self._port}")
            buffer = b""
            while self._running:
                try:
                    chunk = sock.recv(65536)
                except socket.timeout:
                    continue
                if not chunk:
                    raise ConnectionError("Relay closed the connection")
                buffer += chunk
                buffer = self._process_buffer(buffer)

    def _process_buffer(self, buffer: bytes) -> bytes:
        while True:
            if len(buffer) < HEADER_SIZE:
                return buffer
            header_len, value_len = struct.unpack(HEADER_FMT, buffer[:HEADER_SIZE])
            total_len = HEADER_SIZE + header_len + value_len
            if len(buffer) < total_len:
                return buffer

            header = json.loads(buffer[HEADER_SIZE : HEADER_SIZE + header_len])
            value = buffer[HEADER_SIZE + header_len : total_len]
            buffer = buffer[total_len:]
            self._dispatch(header["topic"], value)

    def _dispatch(self, topic: str, value: bytes):
        handler = self._handlers.get(topic)
        if handler is not None:
            handler(_RelayedMessage(value))

    def teardown(self):
        self._logger.info("Shutting down RelayFeedConsumer...")
        self._running = False
        self._thread.join(timeout=5)
