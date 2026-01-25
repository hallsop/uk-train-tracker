import logging
from typing import Callable
from threading import Thread
from queue import Queue
from whatsapp_api_client_python import API as WhatsAppAPI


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
            self._logger.info(f"Recieved message: {msg}")
            msg = self.pre_message_processor(msg)
            self._logger.info(f"Sending message: {msg}")
            self.greenAPI.sending.sendMessage(self._target_number, str(msg))
        self._logger.info("[Worker] Message queue drained and worker stopped.")

    def send_message(self, msg):
        """Helper to queue messages for the background worker."""
        self._message_queue.put(msg)

    def teardown(self):
        self._running = False
        self._message_queue.put(None)
        self._thread.join()
        self._logger.info("Messenger torn down successfully")
