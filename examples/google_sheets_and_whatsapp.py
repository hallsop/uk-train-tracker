import argparse
import time
import logging
import os
from datetime import datetime
from typing import Optional

from uk_train_tracker.service_info import Service, ServiceGroup
from uk_train_tracker.darwin_tracker import DarwinTracker
from uk_train_tracker.kafka_feed import SharedKafkaConsumer
from utils.google_sheets import GoogleSheet
from utils.whatsapp import WhatsappMessenger
from dotenv import load_dotenv

load_dotenv()


class TrackedService(Service):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.last_delay_notif_mins: Optional[int] = None
        self.delay_notif_mins_pending: Optional[int] = None
        self.notified_15: bool = False
        self.notified_5: bool = False
        self.notified_next: bool = False

    @property
    def scheduled_dt(self) -> datetime:
        return datetime.strptime(f"{self.date} {self.time}", "%d/%m/%Y %H:%M")

    @property
    def estimated_dt(self) -> datetime:
        # Fallback to scheduled time if estimated isn't available yet
        time_str = self.estimated_dep if self.estimated_dep else self.time
        return datetime.strptime(f"{self.date} {time_str}", "%d/%m/%Y %H:%M")


class ServiceCoordinator:
    def __init__(
        self,
        spreadsheet: str,
        sheet_name: str,
        whatsapp_num: str,
        feed: Optional[SharedKafkaConsumer] = None,
        messenger: Optional[WhatsappMessenger] = None,
    ):
        """
        ``feed`` and ``messenger`` can be supplied to share a single Kafka
        connection and/or WhatsApp chat with other coordinators (e.g. a
        ``UnitCoordinator``) so multiple trackers can run in parallel. If
        omitted, this coordinator creates and owns its own instances.
        """
        self._logger = logging.getLogger(self.__class__.__name__)
        self._owns_messenger = messenger is None
        self.services: ServiceGroup = ServiceGroup([])
        self.sheet = GoogleSheet(
            spreadsheet_name=spreadsheet,
            sheet_name=sheet_name,
            services=self.services,
            service_class=TrackedService,
        )
        self.messenger = messenger or WhatsappMessenger(
            instance_id=os.environ.get("WHATSAPP_INSTANCE_ID"),
            api_token=os.environ.get("WHATSAPP_API_TOKEN"),
            target_number=whatsapp_num,
        )
        self.tracker = DarwinTracker(
            self.services,
            time_change_callback=self.time_change_callback,
            arrived_callback=self.arrived_callback,
            feed=feed,
        )
        self.send_next_train_trigger = False

    def time_change_callback(self, service: TrackedService):
        delay_mins = int(
            (service.estimated_dt - service.scheduled_dt).total_seconds() / 60
        )

        if delay_mins > 0 and service.last_delay_notif_mins is None:
            service.last_delay_notif_mins = 0

        if service.last_delay_notif_mins is not None:
            # Notify if delay changes by more than 2 minutes
            if abs(service.last_delay_notif_mins - delay_mins) >= 2:
                service.delay_notif_mins_pending = delay_mins

    def arrived_callback(self, _):
        self.send_next_train_trigger = True

    def run(self):
        self._logger.info(
            f"Tracking {len(self.services)} services. Press Ctrl+C to exit."
        )
        try:
            while True:
                with self.services.lock:
                    self._process_updates()
                time.sleep(1)
        except KeyboardInterrupt:
            self._logger.info("\nShutting down tracker...")
        except Exception as e:
            self._logger.exception(e)
        finally:
            self.cleanup()

    def _process_updates(self):
        now = datetime.now()
        # Track which services we need to remove after the loop
        to_remove = []

        for service in self.services:
            if service.cancelled:
                msg = (
                    f"The {service.time} {service.start.crs} -> {service.dest.crs}\n"
                    f"{service.cancel_reason.reason_string}"
                )
                self.messenger.send_message(msg)
                to_remove.append(service)
                continue

            if service.delay_notif_mins_pending is not None:
                service.last_delay_notif_mins = service.delay_notif_mins_pending
                msg = f"The {service.time} from {service.start.name} to {service.dest.name} is now estimated at *{service.estimated_dep}*"
                if service.delay_notif_mins_pending > 0:
                    msg += f" ({service.delay_notif_mins_pending}m delay)"

                if service.late_reason:
                    msg += f"\nReason: {service.late_reason.reason_string}"

                self.messenger.send_message(msg)
                service.delay_notif_mins_pending = None

            est_dep = service.estimated_dt
            remaining = (est_dep - now).total_seconds() / 60

            if 0 < remaining <= 15 and not service.notified_15:
                self._send_departure_alert(service, round(remaining))
                service.notified_15 = True

            if 0 < remaining <= 5 and not service.notified_5:
                self._send_departure_alert(service, round(remaining))
                service.notified_5 = True

            if service.arrived:
                to_remove.append(service)

        if self.send_next_train_trigger:
            self._handle_next_train()

        for service in to_remove:
            self.services.remove_service(service)

    def _send_departure_alert(self, service: TrackedService, mins: int):
        status = "will depart" if service.estimated_dep else "is scheduled to depart"
        msg = f"The {service.time} {service.start.name} to {service.dest.name} {status} in *{mins}* mins"

        if service.platform.number:
            msg += f" from platform {service.platform.number}"

        if service.rid and not service.notified_15:
            msg += f"\nTrack: {service.get_rtt_link()}"

        self.messenger.send_message(msg)

    def _handle_next_train(self):
        self.send_next_train_trigger = False
        next_s = self.services.get_next_service()
        if next_s and not next_s.notified_next:
            next_s.notified_next = True
            diff = next_s.scheduled_dt - datetime.now()

            if diff.total_seconds() > 0:
                hours, rem = divmod(int(diff.total_seconds() // 60), 60)
                time_str = f"{hours}h {rem}m" if hours > 0 else f"{rem}m"
                msg = f"Your next service is the {next_s.time} to {next_s.dest.name}. You have {time_str} until then."
                self.messenger.send_message(msg)

    def cleanup(self):
        self.tracker.teardown()
        self.sheet.teardown()
        if self._owns_messenger:
            self.messenger.teardown()


def main():
    parser = argparse.ArgumentParser(
        description="Track UK trains with WhatsApp alerts."
    )
    parser.add_argument("--spreadsheet_name", type=str, required=True)
    parser.add_argument("--sheet_name", type=str, required=True)
    parser.add_argument("--whatsapp_number", type=str, required=True)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    coordinator = ServiceCoordinator(
        args.spreadsheet_name, args.sheet_name, args.whatsapp_number
    )
    coordinator.run()


if __name__ == "__main__":
    main()
