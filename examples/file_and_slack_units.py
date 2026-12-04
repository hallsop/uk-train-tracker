import argparse
import time
import logging
import os
from threading import Thread

from uk_train_tracker.unit_info import UnitGroup, Unit, ScheduleFormation
from uk_train_tracker.service_info import ServiceGroup
from uk_train_tracker.allocation_consist_tracker import AllocationConsistTracker
from utils.slack import SlackMessenger
from dotenv import load_dotenv

load_dotenv()


class UnitFile:
    """
    Manages a local text file containing a list of Unit IDs to track.
    Expected format: one unit number per line. Blank lines and lines
    starting with '#' are ignored. The file is re-read periodically so
    units can be added/removed while the tracker is running.
    """

    def __init__(self, path: str, unit_group: UnitGroup):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._path = path
        self._unit_group = unit_group
        self._update_interval = 60
        self._running = True
        self._thread = Thread(target=self.sync_worker, daemon=True)
        self._thread.start()

    def read_unit_ids(self) -> set[str]:
        with open(self._path, encoding="utf-8") as f:
            return {
                line.strip()
                for line in f
                if line.strip() and not line.strip().startswith("#")
            }

    def pull(self):
        """Reads the file and updates the UnitGroup with new/removed units."""
        new_unit_ids = self.read_unit_ids()

        with self._unit_group.lock:
            current_ids = {u.unit_id for u in self._unit_group}

            for unit_id in new_unit_ids:
                if unit_id not in current_ids:
                    self._logger.info(f"Adding unit {unit_id} from file.")
                    self._unit_group.add_unit(Unit(unit_id))

            for unit_id in current_ids:
                if unit_id not in new_unit_ids:
                    self._logger.info(f"Removing unit {unit_id} (deleted from file).")
                    self._unit_group.remove_unit_by_id(unit_id)

    def sync_worker(self):
        while self._running:
            try:
                self.pull()
            except Exception as e:
                self._logger.error(f"Error reading units file: {e}")
            time.sleep(self._update_interval)

    def teardown(self):
        self._running = False
        self._thread.join(timeout=2)


class UnitCoordinator:
    def __init__(self, units_file: str, slack_channel: str):
        self._logger = logging.getLogger(self.__class__.__name__)

        self.units = UnitGroup([])
        self.services = ServiceGroup([])

        self.messenger = SlackMessenger(
            bot_token=os.environ.get("SLACK_BOT_TOKEN"),
            channel=slack_channel,
        )

        self.unit_file = UnitFile(units_file, self.units)

        self.tracker = AllocationConsistTracker(
            units=self.units, unit_detected_callback=self._send_unit_alert
        )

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
            msg += f"Tracking Link: <{formation.service.get_rtt_link(detailed=True)}|Realtime Trains>\n"

            if len(consist_ids) > 1:
                others = [unit_id for unit_id in consist_ids if unit_id != unit.unit_id]
                msg += f"Formation: Multiple (*{', '.join(others)}*)"
            else:
                msg += "Formation: *Single Unit*"
            self.messenger.send_message(msg)

    def run(self):
        self._logger.info("Unit Tracker Active. Monitoring units file & Kafka.")
        try:
            while True:
                time.sleep(10)
        except KeyboardInterrupt:
            self._logger.info("Shutting down...")
        finally:
            self.cleanup()

    def cleanup(self):
        self.tracker.teardown()
        self.unit_file.teardown()
        self.messenger.teardown()


def main():
    parser = argparse.ArgumentParser(
        description="Track Units listed in a file and send alerts to Slack."
    )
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

    coordinator = UnitCoordinator(args.units_file, args.slack_channel)
    coordinator.run()


if __name__ == "__main__":
    main()
