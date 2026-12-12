"""Common typing interface shared by SharedKafkaConsumer and RelayFeedConsumer."""

from typing import Callable, Protocol


class FeedSource(Protocol):
    """
    Anything that can hand raw per-topic Kafka messages to a tracker.
    Implemented by both ``SharedKafkaConsumer`` (direct Kafka connection,
    shared in-process) and ``RelayFeedConsumer`` (TCP client of
    ``kafka_relay``, for fully independent processes/containers).
    """

    def register_handler(self, topic: str, handler: Callable) -> None: ...
