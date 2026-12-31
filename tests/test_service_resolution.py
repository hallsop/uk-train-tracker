import logging
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from queue import Queue
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from uk_train_tracker.darwin_types import Platform
from uk_train_tracker.cif_timetable import CifTimetable
from uk_train_tracker.service_info import Service, ServiceGroup
from utils.google_sheets import GoogleSheet


class ServiceResolutionTests(unittest.TestCase):
    def service(self):
        service = object.__new__(Service)
        service.start = SimpleNamespace(crs="AAA", tiploc="START")
        service.dest = SimpleNamespace(crs="BBB", tiploc="END")
        service._date = datetime.now() + timedelta(days=2)
        service.time = "23:59"
        service.uid = None
        service.rid = None
        service.platform = Platform(None)
        service.service_details = []
        service.outbound = False
        return service

    def test_preadded_service_resolves_on_travel_day_from_full_timetable(self):
        service = self.service()
        sheet = object.__new__(GoogleSheet)
        sheet._logger = logging.getLogger("test")
        sheet._warned_rows = set()
        sheet._services = ServiceGroup([service])
        sheet._worksheet = Mock()
        sheet._initial_pull_complete = False
        sheet._next_service_changes = Queue()

        def row():
            return {
                "START": "AAA", "DEST": "BBB",
                "DATE": service.date, "TIME": service.time,
            }

        with patch("uk_train_tracker.service_info.CIF_TIMETABLE.find_service_uid",
                   side_effect=lambda *args, **kwargs: [] if kwargs.get("update") else ["W12345"]) as find_uid, \
             patch("uk_train_tracker.service_info.find_service_rid", return_value="RID123") as find_rid, \
             patch("uk_train_tracker.service_info.find_service_details",
                   return_value=[{"tiploc": "START", "platform": "4"}]):
            sheet._worksheet.get_all_records.return_value = [row()]
            sheet.pull()
            find_uid.assert_not_called()
            find_rid.assert_not_called()

            service._date = datetime.now()
            sheet._worksheet.get_all_records.return_value = [row()]
            sheet.pull()
            self.assertEqual(service.uid, "W12345")
            self.assertEqual(service.rid, "RID123")
            self.assertEqual(service.platform.number, "4")
            self.assertEqual(sheet._services.get_services_by_rid("RID123"), [service])
            self.assertEqual(sheet._services.get_services_by_rid(None), [])
            find_rid.assert_called_once_with("W12345", service.sdd)
            self.assertEqual(find_uid.call_count, 2)

    def test_existing_uid_retried_and_missing_station_mappings_refreshed(self):
        service = self.service()
        service.uid = "W12345"
        service.start.tiploc = None
        service.dest.tiploc = None
        with patch("uk_train_tracker.service_info.CIF_TIMETABLE.get_station",
                   side_effect=["START", "END"]) as station, \
             patch("uk_train_tracker.service_info.CIF_TIMETABLE.find_service_uid") as find_uid, \
             patch("uk_train_tracker.service_info.find_service_rid", return_value="RID123"), \
             patch("uk_train_tracker.service_info.find_service_details", return_value=[]):
            service.check_for_update()
        self.assertEqual(service.rid, "RID123")
        self.assertEqual(service.start.tiploc, "START")
        self.assertEqual(service.dest.tiploc, "END")
        self.assertEqual(station.call_count, 2)
        find_uid.assert_not_called()

    def test_resolution_uses_weekly_fallback_when_daily_files_are_missing(self):
        service = self.service()
        service._date = datetime.now()
        with TemporaryDirectory() as directory:
            weekly = Path(directory)
            (weekly / "weekly_MCA.txt").write_text(
                "BS W12345\n"
                f"LO{'START':<7}{'':6}2359\n"
                f"LT{'END':<7}\n"
            )
            timetable = CifTimetable()
            with patch("uk_train_tracker.service_info.CIF_TIMETABLE", timetable), \
                 patch.object(timetable, "sync_with_gcp"), \
                 patch.object(timetable, "_sync_weekly", return_value=weekly), \
                 patch("uk_train_tracker.cif_timetable.os.path.exists", return_value=False), \
                 patch("uk_train_tracker.service_info.find_service_rid", return_value="RID123"), \
                 patch("uk_train_tracker.service_info.find_service_details", return_value=[]):
                service.check_for_update()
            self.assertEqual((service.uid, service.rid), ("W12345", "RID123"))

    def test_amendments_are_used_and_failed_retry_preserves_ids(self):
        service = self.service()
        service.uid = "OLD"
        service.rid = "OLD_RID"
        with patch("uk_train_tracker.service_info.CIF_TIMETABLE.find_service_uid",
                   side_effect=[[], ["NEW"]]), \
             patch("uk_train_tracker.service_info.find_service_rid", return_value=None):
            service.check_for_update()
        self.assertEqual((service.uid, service.rid), ("OLD", "OLD_RID"))
        with patch("uk_train_tracker.service_info.CIF_TIMETABLE.find_service_uid",
                   side_effect=[[], ["NEW"]]), \
             patch("uk_train_tracker.service_info.find_service_rid",
                   side_effect=[None, "NEW_RID"]), \
             patch("uk_train_tracker.service_info.find_service_details", return_value=[]):
            service.check_for_update()
        self.assertEqual((service.uid, service.rid), ("NEW", "NEW_RID"))


if __name__ == "__main__":
    unittest.main()
