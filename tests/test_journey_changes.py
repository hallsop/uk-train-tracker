import logging
import unittest
from datetime import datetime, timedelta
from queue import Queue
from types import SimpleNamespace
from unittest.mock import Mock

from google_sheets_and_whatsapp import ServiceCoordinator
from uk_train_tracker.service_info import Service, ServiceGroup
from utils.google_sheets import GoogleSheet


class JourneyChangeTests(unittest.TestCase):
    def service(self, time):
        service = object.__new__(Service)
        service.start = SimpleNamespace(crs="AAA", tiploc="START", name="Start")
        service.dest = SimpleNamespace(crs="BBB", tiploc="END", name="End")
        service._date = datetime(2035, 1, 1)
        service.time = time
        service.uid = "U12345"
        service.rid = "RID"
        service.outbound = False
        return service

    def row(self, service):
        return {
            "START": service.start.crs, "DEST": service.dest.crs,
            "DATE": service.date, "TIME": service.time, "OUTBOUND": service.outbound,
        }

    def sheet(self):
        sheet = object.__new__(GoogleSheet)
        sheet._logger = logging.getLogger("test")
        sheet._warned_rows = set()
        sheet._services = ServiceGroup([])
        sheet._worksheet = Mock()
        sheet._service_class = Mock()
        sheet._initial_pull_complete = False
        sheet._next_service_changes = Queue()
        return sheet

    def test_sheet_announces_only_a_new_earliest_service_after_initial_load(self):
        sheet = self.sheet()
        old, earlier, later = self.service("12:00"), self.service("11:00"), self.service("13:00")
        sheet._service_class.from_dict.side_effect = [old, later, earlier]
        sheet._worksheet.get_all_records.return_value = [self.row(old)]
        sheet.pull()
        self.assertEqual(sheet.take_next_service_changes(), [])
        sheet._worksheet.get_all_records.return_value = [self.row(old), self.row(later)]
        sheet.pull()
        self.assertEqual(sheet.take_next_service_changes(), [])
        sheet._worksheet.get_all_records.return_value = [
            self.row(old), self.row(later), self.row(earlier)
        ]
        sheet.pull()
        self.assertEqual(sheet.take_next_service_changes(), [earlier])
        sheet.pull()
        self.assertEqual(sheet.take_next_service_changes(), [])

    def test_replacement_at_a_later_time_is_detected(self):
        sheet = self.sheet()
        old, replacement = self.service("12:00"), self.service("12:30")
        sheet._service_class.from_dict.side_effect = [old, replacement]
        sheet._worksheet.get_all_records.return_value = [self.row(old)]
        sheet.pull()
        sheet._worksheet.get_all_records.return_value = [self.row(replacement)]
        sheet.pull()
        self.assertEqual(sheet.take_next_service_changes(), [replacement])

    def test_change_alert_suppresses_outbound_and_stale_changes(self):
        bot = object.__new__(ServiceCoordinator)
        bot._logger = logging.getLogger("test")
        bot._send_service_message = Mock()
        now = datetime.now()
        service = SimpleNamespace(
            outbound=False, cancelled=False, scheduled_dt=now + timedelta(minutes=45),
            time="14:00", start=SimpleNamespace(name="Start"),
            dest=SimpleNamespace(name="End"), notified_next=False,
            get_id=lambda: "service",
        )
        bot.services = SimpleNamespace(get_next_service=lambda: service)
        service.outbound = True
        bot._notify_next_service_changed(service, now)
        bot._send_service_message.assert_not_called()
        service.outbound = False
        bot.services = SimpleNamespace(get_next_service=lambda: None)
        bot._notify_next_service_changed(service, now)
        bot._send_service_message.assert_not_called()
        bot.services = SimpleNamespace(get_next_service=lambda: service)
        bot._notify_next_service_changed(service, now)
        message, sent_service = bot._send_service_message.call_args.args
        self.assertIn("next service has changed", message)
        self.assertIn("45m", message)
        self.assertIs(sent_service, service)
        self.assertTrue(service.notified_next)

    def test_outbound_calling_points_use_only_public_intermediate_stops(self):
        bot = object.__new__(ServiceCoordinator)
        bot._logger = logging.getLogger("test")
        service = self.service("12:00")
        service.service_details = [
            {"tiploc": "BEFORE", "locationName": "Before", "sta": "11:00"},
            {"tiploc": "START", "sta": "12:00"},
            {"tiploc": "ONE", "locationName": "First", "sta": "2035-01-01T12:06:00"},
            {"tiploc": "PASS", "locationName": "Passing", "sta": "12:07", "isPass": True},
            {"tiploc": "DEPOT", "locationName": "Depot", "sta": "12:08", "isOperational": True},
            {"tiploc": "TWO", "crs": "TWO", "sta": "00:00", "staSpecified": False, "std": "12:10"},
            {"tiploc": "END", "sta": "12:20"},
            {"tiploc": "AFTER", "locationName": "After", "sta": "12:30"},
        ]
        self.assertEqual(
            bot._outbound_calling_points(service), "Calling at: First 12:06, TWO 12:10"
        )
        service.service_details = service.service_details[:-2]
        self.assertEqual(bot._outbound_calling_points(service), "")

    def test_calling_points_only_in_outbound_fifteen_minute_alert(self):
        bot = object.__new__(ServiceCoordinator)
        bot._logger = logging.getLogger("test")
        bot._send_service_message = Mock()
        bot.allocation_tracker = None
        service = self.service("12:00")
        service.outbound = True
        service.estimated_dep = None
        service.notified_15 = False
        service.platform = SimpleNamespace(number="1")
        service.service_details = [
            {"tiploc": "START"},
            {"tiploc": "ONE", "locationName": "First", "sta": "12:06"},
            {"tiploc": "END"},
        ]
        bot._send_departure_alert(service, 15)
        self.assertIn("Calling at: First 12:06", bot._send_service_message.call_args.args[0])
        service.notified_15 = True
        bot._send_departure_alert(service, 5)
        self.assertNotIn("Calling at:", bot._send_service_message.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
