import logging
from typing import Callable
from threading import Thread
from queue import Queue

from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError


class SlackMessenger:
    def __init__(
        self,
        bot_token: str,
        channel: str,
        pre_message_processor: Callable[[str], str] = lambda x: x,
    ):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._client = WebClient(token=bot_token)
        self._channel = channel
        self._message_queue = Queue()
        self.pre_message_processor = pre_message_processor

        self._running = True
        self._thread = Thread(target=self.do_update)
        self._thread.start()

    def do_update(self):
        """Background thread to handle Slack API calls without blocking the main loop."""
        while self._running:
            msg = self._message_queue.get()
            if msg is None:
                self._message_queue.task_done()
                break
            self._logger.info(f"Received message: {msg}")
            msg = self.pre_message_processor(msg)
            self._logger.info(f"Sending message: {msg}")
            try:
                self._client.chat_postMessage(channel=self._channel, text=str(msg))
            except SlackApiError as e:
                self._logger.error(f"Error sending Slack message: {e.response['error']}")
        self._logger.info("[Worker] Message queue drained and worker stopped.")

    def send_message(self, msg):
        """Helper to queue messages for the background worker."""
        self._message_queue.put(msg)

    def teardown(self):
        self._running = False
        self._message_queue.put(None)
        self._thread.join()
        self._logger.info("Messenger torn down successfully")
