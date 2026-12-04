import argparse
import time
import logging
import os
from threading import Thread
from typing import Callable

import gspread
from uk_train_tracker.unit_info import UnitGroup, Unit, ScheduleFormation
from uk_train_tracker.service_info import ServiceGroup
from uk_train_tracker.allocation_consist_tracker import AllocationConsistTracker
from utils.whatsapp import WhatsappMessenger
from utils.slack import SlackMessenger
from dotenv import load_dotenv

load_dotenv()

SHEET = "sheet"
FILE = "file"


class SharedUnits:
    """
    A single UnitGroup fed by several sources. Each source only adds/removes
    its own units, so a unit is only dropped once no source lists it.
    """

    def __init__(self, unit_group: UnitGroup):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._unit_group = unit_group
        self._sources: dict[str, set[str]] = {}

    def ids_for(self, source: str) -> set[str]:
        with self._unit_group.lock:
            return set(self._sources.get(source, set()))

    def sync(self, source: str, new_ids: set[str]):
        with self._unit_group.lock:
            old_ids = self._sources.get(source, set())
            self._sources[source] = new_ids
            others = set().union(
                *(ids for name, ids in self._sources.items() if name != source)
            )
            current_ids = {u.unit_id for u in self._unit_group}

            for unit_id in new_ids - current_ids:
                self._logger.info(f"Adding unit {unit_id} from {source}.")
                self._unit_group.add_unit(Unit(unit_id))

            for unit_id in (old_ids - new_ids) - others:
                self._logger.info(f"Removing unit {unit_id} (deleted from {source}).")
                self._unit_group.remove_unit_by_id(unit_id)


class UnitSource:
    """Periodically reads unit IDs from a source and syncs them into SharedUnits."""

    def __init__(
        self, name: str, read_ids: Callable[[], set[str]], shared: SharedUnits
    ):
        self._logger = logging.getLogger(f"UnitSource[{name}]")
        self._name = name
        self._read_ids = read_ids
        self._shared = shared
        self._update_interval = 60
        self._running = True
        self._thread = Thread(target=self.sync_worker, daemon=True)
        self._thread.start()

    def sync_worker(self):
        while self._running:
            try:
                self._shared.sync(self._name, {i for i in self._read_ids() if i})
            except Exception as e:
                self._logger.error(f"Error syncing units from {self._name}: {e}")
            time.sleep(self._update_interval)

    def teardown(self):
        self._running = False
        self._thread.join(timeout=2)


def sheet_reader(spreadsheet_name: str, sheet_name: str) -> Callable[[], set[str]]:
    """Unit IDs are read from the first column of the sheet (below a header row)."""
    client = gspread.service_account("service_account.json")
    worksheet = client.open(spreadsheet_name).worksheet(sheet_name)

    def read() -> set[str]:
        records = worksheet.get_all_records()
        return {str(list(row.values())[0]).strip() for row in records if row}

    return read


def file_reader(path: str) -> Callable[[], set[str]]:
    """One unit ID per line; blank lines and lines starting with '#' are ignored."""

    def read() -> set[str]:
        with open(path, encoding="utf-8") as f:
            return {
                line.strip()
                for line in f
                if line.strip() and not line.strip().startswith("#")
            }

    return read


def build_alert(unit: Unit, formation: ScheduleFormation, link: str) -> str:
    consist_ids = [u.unit_id for u in formation.units]

    msg = f"🚆 *Unit Alert: {unit.unit_id}*\n"
    msg += f"Service UID: `{unit.current_uid}`\n"
    try:
        msg += f"Service Details: {formation.service.time} from {formation.service.start.name} to {formation.service.dest.name}\n"
    except Exception:
        msg += f"Service Details: {formation.service.time} from {formation.service.start.tiploc} to {formation.service.dest.tiploc}\n"
    msg += f"Tracking Link: {link}\n"

    if len(consist_ids) > 1:
        others = [unit_id for unit_id in consist_ids if unit_id != unit.unit_id]
        msg += f"Formation: Multiple (*{', '.join(others)}*)"
    else:
        msg += "Formation: *Single Unit*"
    return msg


class UnitCoordinator:
    """
    Runs a single Kafka consumer (so only one consumer group is needed) and
    routes alerts: units from the Google Sheet go to WhatsApp, units from the
    units file go to Slack.
    """

    def __init__(
        self,
        spreadsheet: str,
        sheet_name: str,
        whatsapp_num: str,
        units_file: str,
        slack_channel: str,
    ):
        self._logger = logging.getLogger(self.__class__.__name__)

        self.units = UnitGroup([])
        self.shared = SharedUnits(self.units)
        # Separate de-duplication per destination
        self.whatsapp_services = ServiceGroup([])
        self.slack_services = ServiceGroup([])

        self.whatsapp = WhatsappMessenger(
            instance_id=os.environ.get("WHATSAPP_INSTANCE_ID"),
            api_token=os.environ.get("WHATSAPP_API_TOKEN"),
            target_number=whatsapp_num,
        )
        self.slack = SlackMessenger(
            bot_token=os.environ.get("SLACK_BOT_TOKEN"),
            channel=slack_channel,
        )

        self.sources = [
            UnitSource(SHEET, sheet_reader(spreadsheet, sheet_name), self.shared),
            UnitSource(FILE, file_reader(units_file), self.shared),
        ]

        self.tracker = AllocationConsistTracker(
            units=self.units, unit_detected_callback=self._send_unit_alert
        )

    def _send_unit_alert(self, unit: Unit, formation: ScheduleFormation):
        if not formation.service:
            return

        link = formation.service.get_rtt_link(detailed=True)

        if unit.unit_id in self.shared.ids_for(SHEET):
            if not self.whatsapp_services.get_services_by_rid(formation.service.rid):
                self.whatsapp_services.add_service(formation.service)
                self.whatsapp.send_message(build_alert(unit, formation, link))

        if unit.unit_id in self.shared.ids_for(FILE):
            if not self.slack_services.get_services_by_rid(formation.service.rid):
                self.slack_services.add_service(formation.service)
                self.slack.send_message(
                    build_alert(unit, formation, f"<{link}|Realtime Trains>")
                )

    def run(self):
        self._logger.info(
            "Unit Tracker Active. Monitoring Google Sheet, units file & Kafka."
        )
        try:
            while True:
                time.sleep(10)
        except KeyboardInterrupt:
            self._logger.info("Shutting down...")
        finally:
            self.cleanup()

    def cleanup(self):
        self.tracker.teardown()
        for source in self.sources:
            source.teardown()
        self.whatsapp.teardown()
        self.slack.teardown()


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Track units from a Google Sheet (alerts to WhatsApp) and a units "
            "file (alerts to Slack) using a single Kafka consumer."
        )
    )
    parser.add_argument("--spreadsheet_name", type=str, required=True)
    parser.add_argument("--sheet_name", type=str, required=True)
    parser.add_argument("--whatsapp_number", type=str, required=True)
    parser.add_argument(
        "--units_file",
        type=str,
        required=True,
        help="Path to a text file with one unit number per line ('#' for comments).",
    )
    parser.add_argument(
        "--slack_channel",
        type=str,
        required=True,
        help="Slack channel ID or name (e.g. C0123456789 or #trains).",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
    )

    coordinator = UnitCoordinator(
        args.spreadsheet_name,
        args.sheet_name,
        args.whatsapp_number,
        args.units_file,
        args.slack_channel,
    )
    coordinator.run()


if __name__ == "__main__":
    main()
