"""
TCP broadcast relay for the Rail Data Marketplace Kafka feed.

Some Kafka setups only allow a single active consumer connection per
account. This relay is the one process that opens that connection; any
number of independent client processes (``RelayFeedConsumer``) can then
connect to it over a plain TCP socket to receive a copy of every message,
without each needing their own Kafka connection.

Run as a standalone service with:

    python -m uk_train_tracker.kafka_relay
"""

import logging
import os
import socket
import threading
import time
from typing import List

from uk_train_tracker.constants import DARWIN_KAFKA, ALLOC_CONSIST_KAFKA
from uk_train_tracker.kafka_feed import SharedKafkaConsumer
from uk_train_tracker.relay_protocol import pack_frame


class KafkaRelayServer:
    """
    Owns the single upstream Kafka connection (via ``SharedKafkaConsumer``)
    and broadcasts every raw message to all currently connected TCP clients.
    """

    def __init__(self, host: str, port: int, topics: List[str]):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._clients_lock = threading.Lock()
        self._clients: List[socket.socket] = []

        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((host, port))
        self._server_sock.listen()
        self._server_sock.settimeout(1.0)

        self._running = True
        self._accept_thread = threading.Thread(
            name="Relay Accept", target=self._accept_loop
        )
        self._accept_thread.start()

        self._feed = SharedKafkaConsumer(topics=topics)
        for topic in topics:
            self._feed.register_handler(
                topic, lambda msg, topic=topic: self._on_message(topic, msg)
            )

        self._logger.info(f"Kafka relay listening on {host}:{port} for topics {topics}")

    def _accept_loop(self):
        while self._running:
            try:
                conn, addr = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            self._logger.info(f"Relay client connected: {addr}")
            with self._clients_lock:
                self._clients.append(conn)

    def _on_message(self, topic: str, msg):
        frame = pack_frame(topic, msg.value())
        with self._clients_lock:
            dead = []
            for conn in self._clients:
                try:
                    conn.sendall(frame)
                except OSError:
                    dead.append(conn)
            for conn in dead:
                self._clients.remove(conn)
                conn.close()

    def teardown(self):
        self._logger.info("Shutting down KafkaRelayServer...")
        self._running = False
        self._feed.teardown()
        self._server_sock.close()
        self._accept_thread.join(timeout=5)
        with self._clients_lock:
            for conn in self._clients:
                conn.close()
            self._clients.clear()
        self._logger.info("Kafka relay torn down successfully")


def main():
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    host = os.environ.get("KAFKA_RELAY_HOST", "0.0.0.0")
    port = int(os.environ.get("KAFKA_RELAY_PORT", "8765"))

    server = KafkaRelayServer(
        host=host,
        port=port,
        topics=[DARWIN_KAFKA.TOPIC_NAME, ALLOC_CONSIST_KAFKA.TOPIC_NAME],
    )

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        server.teardown()


if __name__ == "__main__":
    main()
