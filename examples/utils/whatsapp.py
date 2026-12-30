import logging
import time
from typing import Any, Callable, Dict, Optional
from threading import Thread
from queue import Queue
from whatsapp_api_client_python import API as WhatsAppAPI

# Green API rejects any message over 20000 characters with a 400. Stay
# comfortably under that so we never fail to deliver (and never cause a
# feedback loop via WhatsAppLogHandler reporting that failure).
MAX_MESSAGE_LENGTH = 15000

# Waits (seconds) between attempts when a send fails on a connection error or
# server-side error (the client library only logs these, it doesn't raise).
# About 2 minutes in total before giving up.
SEND_RETRY_DELAYS = (5, 10, 20, 30, 60)


class WhatsappMessenger:
    def __init__(
        self,
        instance_id: str,
        api_token: str,
        target_number: str,
        pre_message_processor: Callable[..., str] = lambda x: x,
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
            queued = self._message_queue.get()
            if queued is None:
                self._message_queue.task_done()
                break
            msg, processor_kwargs = queued
            self._logger.info(f"Received message: {msg}")
            try:
                processed = self.pre_message_processor(msg, **processor_kwargs)
            except Exception as e:
                self._logger.warning(
                    f"Message pre-processing failed ({e}); sending original text"
                )
                processed = None
            # Never send an empty/"None" message if the processor (e.g. the
            # Gemini rewrite) came back with nothing.
            msg = str(processed) if processed and str(processed).strip() else str(msg)
            if len(msg) > MAX_MESSAGE_LENGTH:
                omitted = len(msg) - MAX_MESSAGE_LENGTH
                msg = msg[:MAX_MESSAGE_LENGTH] + f"\n...[truncated, {omitted} chars omitted]"
            self._logger.info(f"Sending message: {msg}")
            try:
                self._send_with_retry(msg)
            except Exception as e:
                # Keep the worker alive so later messages still go out.
                self._logger.warning(f"Failed to send WhatsApp message: {e}")
            finally:
                self._message_queue.task_done()
        self._logger.info("[Worker] Message queue drained and worker stopped.")

    def _send_with_retry(self, msg):
        for attempt, delay in enumerate((*SEND_RETRY_DELAYS, None), start=1):
            response = self.greenAPI.sending.sendMessage(self._target_number, msg)
            code = getattr(response, "code", None)
            if code == 200:
                if attempt > 1:
                    self._logger.info(f"Message sent on attempt {attempt}")
                return
            # 4xx (other than rate limiting) means the request itself is bad,
            # so retrying won't help.
            retryable = code is None or code == 429 or code >= 500
            if not retryable or delay is None or not self._running:
                self._logger.error(
                    f"Giving up sending WhatsApp message after {attempt} "
                    f"attempt(s) (status {code}): {getattr(response, 'error', '')}"
                )
                return
            self._logger.warning(
                f"WhatsApp send failed (status {code}), retrying in {delay}s"
            )
            time.sleep(delay)

    def send_message(self, msg, *, processor_kwargs: Optional[Dict[str, Any]] = None):
        """Helper to queue messages for the background worker."""
        self._message_queue.put((msg, dict(processor_kwargs or {})))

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

    # Errors from sending WhatsApp messages themselves are only logged
    # locally: forwarding them would mean sending another WhatsApp message
    # about a failed WhatsApp message, which can loop.
    IGNORED_LOGGERS = ("whatsapp-api-client-python", "WhatsappMessenger")

    # Errors from the same line of code are forwarded at most once per this
    # many seconds (repeats are counted and reported with the next one), so
    # an error hit on every message can't flood the chat.
    RATE_LIMIT_S = 600

    def __init__(self, messenger: WhatsappMessenger, level=logging.ERROR):
        super().__init__(level=level)
        self._messenger = messenger
        # (logger, file, line) -> (time last forwarded, repeats suppressed)
        self._last_sent = {}

    def emit(self, record: logging.LogRecord):
        if record.name.startswith(self.IGNORED_LOGGERS):
            return
        try:
            key = (record.name, record.pathname, record.lineno)
            last, suppressed = self._last_sent.get(key, (0.0, 0))
            if record.created - last < self.RATE_LIMIT_S:
                self._last_sent[key] = (last, suppressed + 1)
                return
            self._last_sent[key] = (record.created, 0)
            note = (
                f"\n(+{suppressed} similar since last report; "
                f"muted for {self.RATE_LIMIT_S // 60} min)"
                if suppressed
                else ""
            )
            self._messenger.send_message(
                f"[{record.levelname}] {self.format(record)}{note}"
            )
        except Exception:
            # Never let error-reporting itself crash the app.
            pass
