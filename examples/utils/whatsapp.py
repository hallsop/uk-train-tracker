import logging
from typing import Callable
from threading import Thread
from queue import Queue
from whatsapp_api_client_python import API as WhatsAppAPI

# Green API rejects any message over 20000 characters with a 400. Stay
# comfortably under that so we never fail to deliver (and never cause a
# feedback loop via WhatsAppLogHandler reporting that failure).
MAX_MESSAGE_LENGTH = 15000


class WhatsappMessenger:
    def __init__(
        self,
        instance_id: str,
        api_token: str,
        target_number: str,
        pre_message_processor: Callable[[str], str] = lambda x: x,
    ):
        self._logger = logging.getLogger(self.__class__.__name__)
        self.greenAPI = WhatsAppAPI.GreenAPI(instance_id, api_token)
        self._target_number = target_number
        self._message_queue = Queue()
        self.pre_message_processor = pre_message_processor

        self._running = True
        self._thread = Thread(target=self.do_update)
        self._thread.start()

    def do_update(self):
        """Background thread to handle WhatsApp API calls without blocking the main loop."""
        while self._running:
            msg = self._message_queue.get()
            if msg is None:
                self._message_queue.task_done()
                break
            self._logger.info(f"Received message: {msg}")
            msg = str(self.pre_message_processor(msg))
            if len(msg) > MAX_MESSAGE_LENGTH:
                omitted = len(msg) - MAX_MESSAGE_LENGTH
                msg = msg[:MAX_MESSAGE_LENGTH] + f"\n...[truncated, {omitted} chars omitted]"
            self._logger.info(f"Sending message: {msg}")
            self.greenAPI.sending.sendMessage(self._target_number, msg)
        self._logger.info("[Worker] Message queue drained and worker stopped.")

    def send_message(self, msg):
        """Helper to queue messages for the background worker."""
        self._message_queue.put(msg)

    def teardown(self):
        self._running = False
        self._message_queue.put(None)
        self._thread.join()
        self._logger.info("Messenger torn down successfully")


class WhatsAppLogHandler(logging.Handler):
    """
    A ``logging.Handler`` that forwards log records at or above its level
    (``ERROR`` by default) to a ``WhatsappMessenger``, so operational
    errors across the whole process (trackers, sheet sync, Kafka, etc.)
    get sent to a debug WhatsApp number without needing to instrument
    every try/except individually.
    """

    def __init__(self, messenger: WhatsappMessenger, level=logging.ERROR):
        super().__init__(level=level)
        self._messenger = messenger

    def emit(self, record: logging.LogRecord):
        try:
            self._messenger.send_message(f"[{record.levelname}] {self.format(record)}")
        except Exception:
            # Never let error-reporting itself crash the app.
            pass
