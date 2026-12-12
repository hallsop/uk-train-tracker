import argparse
import time
import logging
import os
from threading import Thread
from typing import Optional

import gspread
from uk_train_tracker.unit_info import UnitGroup, Unit, ScheduleFormation
from uk_train_tracker.service_info import Service, ServiceGroup, Station, DarwinTime
from uk_train_tracker.allocation_consist_tracker import AllocationConsistTracker
from uk_train_tracker.feed_source import FeedSource
from utils.whatsapp import WhatsappMessenger
from dotenv import load_dotenv

load_dotenv()


# Service info cache and lookup by RID using Service class
from uk_train_tracker.service_info import Service
from uk_train_tracker.darwin_types import UID


class UnitSheet:
    """
    Manages a Google Sheet containing a list of Unit IDs to track.
    Expected sheet format: A single column with a header (e.g., 'Unit Number').
    """

    def __init__(self, spreadsheet_name: str, sheet_name: str, unit_group: UnitGroup):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._client = gspread.service_account("service_account.json")
        self._worksheet = self._client.open(spreadsheet_name).worksheet(sheet_name)
        self._unit_group = unit_group
        self._update_interval = 60
        self._running = True
        self._thread = Thread(target=self.sync_worker, daemon=True)
        self._thread.start()

    def pull(self):
        """Reads the sheet and updates the UnitGroup with new/removed units."""
        # Assuming unit IDs are in the first column
        records = self._worksheet.get_all_records()
        # Extract the ID from whatever the header name is (first key in dict)
        new_unit_ids = {str(list(row.values())[0]).strip() for row in records if row}

        with self._unit_group.lock:
            current_ids = {u.unit_id for u in self._unit_group}

            # Add new units
            for unit_id in new_unit_ids:
                if unit_id and unit_id not in current_ids:
                    self._logger.info(f"Adding unit {unit_id} from sheet.")
                    self._unit_group.add_unit(Unit(unit_id))

            # Remove units no longer in sheet
            for unit_id in current_ids:
                if unit_id not in new_unit_ids:
                    self._logger.info(f"Removing unit {unit_id} (deleted from sheet).")
                    self._unit_group.remove_unit_by_id(unit_id)

    def sync_worker(self):
        while self._running:
            try:
                self.pull()
            except Exception as e:
                self._logger.error(f"Error syncing Google Sheet: {e}")
            time.sleep(self._update_interval)

    def teardown(self):
        self._running = False
        self._thread.join(timeout=2)


class UnitCoordinator:
    def __init__(
        self,
        spreadsheet: str,
        sheet_name: str,
        whatsapp_num: str,
        feed: Optional[FeedSource] = None,
        messenger: Optional[WhatsappMessenger] = None,
    ):
        """
        ``feed`` and ``messenger`` can be supplied to share a single Kafka
        connection and/or WhatsApp chat with other coordinators (e.g. a
        ``ServiceCoordinator``) so multiple trackers can run in parallel. If
        omitted, this coordinator creates and owns its own instances.
        """
        self._logger = logging.getLogger(self.__class__.__name__)
        self._owns_messenger = messenger is None

        # 1. Initialize empty group
        self.units = UnitGroup([])
        self.services = ServiceGroup([])

        # 2. Setup WhatsApp
        # Uses the shared Green API instance/token (one WhatsApp sending
        # account can message any number of target numbers) but its own
        # target number, so this can run as a fully independent bot from
        # the pub crawl tracker.
        self.messenger = messenger or WhatsappMessenger(
            instance_id=os.environ.get("WHATSAPP_INSTANCE_ID"),
            api_token=os.environ.get("WHATSAPP_API_TOKEN"),
            target_number=whatsapp_num,
        )

        # 3. Setup Google Sheet Sync
        self.sheet = UnitSheet(spreadsheet, sheet_name, self.units)

        # 4. Initialize Tracker
        self.tracker = AllocationConsistTracker(
            units=self.units, unit_detected_callback=self._send_unit_alert, feed=feed
        )

        self.last_seen_uid = {}

    def _send_unit_alert(self, unit: Unit, formation: ScheduleFormation):
        if not formation.service:
            return

        consist_ids = [u.unit_id for u in formation.units]

        msg = f"🚆 *Unit Alert: {unit.unit_id}*\n"
        msg += f"Service UID: `{unit.current_uid}`\n"

        existing = self.services.get_services_by_rid(formation.service.rid)
        if not existing:
            self.services.add_service(formation.service)

            try:
                msg += f"Service Details: {formation.service.time} from {formation.service.start.name} to {formation.service.dest.name}\n"
            except Exception:
                msg += f"Service Details: {formation.service.time} from {formation.service.start.tiploc} to {formation.service.dest.tiploc}\n"
            msg += f"Tracking Link: {formation.service.get_rtt_link(detailed=True)}\n"

            if len(consist_ids) > 1:
                others = [unit_id for unit_id in consist_ids if unit_id != unit.unit_id]
                msg += f"Formation: Multiple (*{', '.join(others)}*)"
            else:
                msg += "Formation: *Single Unit*"
            self.messenger.send_message(msg)

    def run(self):
        self._logger.info("Unit Tracker Active. Monitoring Google Sheet & Kafka.")
        try:
            while True:
                time.sleep(10)
        except KeyboardInterrupt:
            self._logger.info("Shutting down...")
        finally:
            self.cleanup()

    def cleanup(self):
        self.tracker.teardown()
        self.sheet.teardown()
        if self._owns_messenger:
            self.messenger.teardown()


def main():
    parser = argparse.ArgumentParser(description="Track Units via Google Sheet list.")
    parser.add_argument("--spreadsheet_name", type=str, required=True)
    parser.add_argument("--sheet_name", type=str, required=True)
    parser.add_argument("--whatsapp_number", type=str, required=True)
    parser.add_argument(
        "--kafka_relay_host",
        type=str,
        default=None,
        help=(
            "Host of a uk_train_tracker.kafka_relay server to receive the "
            "Kafka feed from, instead of connecting to Kafka directly. Use "
            "this to run as an independent process/container alongside "
            "other trackers sharing one relay."
        ),
    )
    parser.add_argument("--kafka_relay_port", type=int, default=8765)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
    )

    feed = None
    if args.kafka_relay_host:
        from uk_train_tracker.relay_feed import RelayFeedConsumer

        feed = RelayFeedConsumer(args.kafka_relay_host, args.kafka_relay_port)

    coordinator = UnitCoordinator(
        args.spreadsheet_name, args.sheet_name, args.whatsapp_number, feed=feed
    )
    try:
        coordinator.run()
    finally:
        if feed is not None:
            feed.teardown()


if __name__ == "__main__":
    main()
