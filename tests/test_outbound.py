import logging
import unittest
from collections import deque
from datetime import datetime, timedelta
from queue import Queue
from types import SimpleNamespace
from unittest.mock import Mock, patch

from pub_crawl_bot import PubCrawlServiceCoordinator
from uk_train_tracker.service_info import Service, ServiceGroup
from utils.google_sheets import GoogleSheet
from utils.whatsapp import WhatsappMessenger


class OutboundTests(unittest.TestCase):
    def make_service(self):
        service = object.__new__(Service)
        service.start = SimpleNamespace(crs="AAA")
        service.dest = SimpleNamespace(crs="BBB")
        service._date = datetime(2030, 1, 1)
        service.time = "09:00"
        service.uid = "U12345"
        service.rid = "RID"
        service.platform = SimpleNamespace(number="2")
        service.outbound = False
        return service

    def make_sheet(self, service):
        sheet = object.__new__(GoogleSheet)
        sheet._logger = logging.getLogger("test")
        sheet._warned_rows = set()
        sheet._services = ServiceGroup([service])
        sheet._worksheet = Mock()
        sheet._initial_pull_complete = False
        sheet._next_service_changes = Queue()
        sheet._service_class = Service
        return sheet

    def make_bot(self, replies):
        bot = object.__new__(PubCrawlServiceCoordinator)
        bot._logger = logging.getLogger("test")
        bot.seed = 0
        bot.recent_lines = deque(maxlen=15)
        bot._mins_to_next_departure = lambda: 40
        bot.client = SimpleNamespace(
            models=SimpleNamespace(
                generate_content=Mock(
                    side_effect=[SimpleNamespace(text=reply) for reply in replies]
                )
            )
        )
        return bot

    def test_checkbox_values_and_initial_service(self):
        for value in (True, "TRUE", " true "):
            self.assertTrue(Service._parse_outbound(value))
        for value in (False, "FALSE", "", None):
            self.assertFalse(Service._parse_outbound(value))
        with self.assertRaises(ValueError):
            Service._parse_outbound("yes")
        with patch("uk_train_tracker.service_info.Station.from_crs") as station, \
             patch("uk_train_tracker.service_info.find_service_details", return_value=[]):
            station.side_effect = lambda crs: SimpleNamespace(crs=crs)
            service = Service.from_dict({
                "START": "AAA", "DEST": "BBB", "DATE": "01/01/2030",
                "TIME": "09:00", "UID": "U12345", "RID": "RID", "OUTBOUND": True,
            })
        self.assertTrue(service.outbound)

    def test_sheet_updates_checkbox_for_existing_service(self):
        service = self.make_service()
        sheet = self.make_sheet(service)
        row = {
            "START": "AAA", "DEST": "BBB", "DATE": "01/01/2030",
            "TIME": "09:00", "OUTBOUND": True,
        }
        sheet._worksheet.get_all_records.return_value = [row]
        sheet.pull()
        self.assertTrue(service.outbound)
        row["OUTBOUND"] = False
        sheet.pull()
        self.assertFalse(service.outbound)

    def test_sheet_push_preserves_inserted_checkbox(self):
        service = self.make_service()
        sheet = self.make_sheet(service)
        sheet._worksheet.get_all_values.return_value = [
            ["START", "DEST", "DATE", "TIME", "OUTBOUND", "UID", "RID", "PLATFORM"],
            ["AAA", "BBB", "01/01/2030", "09:00", "TRUE", "", "", ""],
        ]
        sheet.push()
        updates = sheet._worksheet.batch_update.call_args.args[0]
        self.assertEqual(
            updates,
            [
                {"range": "F2", "values": [["U12345"]]},
                {"range": "G2", "values": [["RID"]]},
                {"range": "H2", "values": [["2"]]},
            ],
        )

    def test_queued_alert_keeps_its_service_flag(self):
        messenger = object.__new__(WhatsappMessenger)
        messenger._logger = logging.getLogger("test")
        messenger._message_queue = Queue()
        messenger._running = True
        messenger.pre_message_processor = Mock(side_effect=lambda msg, **kwargs: msg)
        messenger._send_with_retry = Mock()
        bot = object.__new__(PubCrawlServiceCoordinator)
        bot.messenger = messenger
        service = self.make_service()
        service.outbound = True
        bot._send_service_message("outbound", service)
        service.outbound = False
        bot._send_service_message("later", service)
        messenger._message_queue.put(None)
        messenger.do_update()
        self.assertEqual(
            messenger.pre_message_processor.call_args_list,
            [unittest.mock.call("outbound", outbound=True, unit_info=""),
             unittest.mock.call("later", outbound=False, unit_info="")],
        )

    def test_next_train_skips_outbound_and_allows_unchecked_service(self):
        bot = object.__new__(PubCrawlServiceCoordinator)
        bot._logger = logging.getLogger("test")
        bot.messenger = Mock()
        bot.send_next_train_trigger = True
        service = SimpleNamespace(
            outbound=True,
            notified_next=False,
            scheduled_dt=datetime.now() + timedelta(minutes=40),
            time="09:00",
            start=SimpleNamespace(crs="AAA"),
            dest=SimpleNamespace(crs="BBB", name="Destination"),
            get_id=lambda: "service",
        )
        bot.services = SimpleNamespace(get_next_service=lambda: service)
        bot._handle_next_train()
        bot.messenger.send_message.assert_not_called()
        self.assertFalse(service.notified_next)
        self.assertFalse(bot.send_next_train_trigger)

        service.outbound = False
        bot.send_next_train_trigger = True
        bot._handle_next_train()
        self.assertTrue(service.notified_next)
        self.assertEqual(
            bot.messenger.send_message.call_args.kwargs,
            {"processor_kwargs": {"outbound": False, "unit_info": ""}},
        )

    def test_outbound_departure_alert_is_still_sent(self):
        bot = object.__new__(PubCrawlServiceCoordinator)
        bot.messenger = Mock()
        bot.allocation_tracker = None
        service = self.make_service()
        service.outbound = True
        service.estimated_dep = None
        service.notified_15 = True
        service.start.name = "Start"
        service.dest.name = "Destination"
        bot._send_departure_alert(service, 5)
        bot.messenger.send_message.assert_called_once()
        self.assertIn(
            "in *5* mins", bot.messenger.send_message.call_args.args[0]
        )
        self.assertTrue(
            bot.messenger.send_message.call_args.kwargs["processor_kwargs"]["outbound"]
        )

    def test_outbound_prompt_retries_drink_reference_and_preserves_details(self):
        bot = self.make_bot(["Plenty of time for a pint!", "All aboard for the adventure!"])
        message = "The 09:00 AAA to BBB\nTrack: https://example.com/train"
        result = bot.alter_text_pub_train_style(
            message, outbound=True, unit_info="Unit 800123"
        )
        self.assertEqual(
            result,
            "The *09:00* AAA to BBB\nAll aboard for the adventure!\n"
            "Track: https://example.com/train",
        )
        self.assertEqual(bot.client.models.generate_content.call_count, 2)
        config = bot.client.models.generate_content.call_args.kwargs["config"]
        self.assertIn("outbound journey to the first pub", config.system_instruction)
        self.assertIn("Class 800", config.system_instruction)
        self.assertNotIn("Blend in British pub culture", config.system_instruction)

    def test_unit_numbers_are_removed_before_queueing(self):
        bot = object.__new__(PubCrawlServiceCoordinator)
        bot.messenger = Mock()
        bot._send_service_message(
            "Train update\nTrack: https://example.com/train\n"
            "Unit 800123+802001 | 10 coaches | ♿ accessible toilet",
            self.make_service(),
        )
        self.assertEqual(
            bot.messenger.send_message.call_args.args[0],
            "Train update\nTrack: https://example.com/train\n"
            "Allocation: 10 coaches | ♿ accessible toilet",
        )
        self.assertEqual(
            bot.messenger.send_message.call_args.kwargs["processor_kwargs"]["unit_info"],
            "Unit 800123+802001",
        )

    def test_unit_only_line_is_removed_before_queueing(self):
        bot = object.__new__(PubCrawlServiceCoordinator)
        bot.messenger = Mock()
        bot._send_service_message("Train update\nUnit 800123", self.make_service())
        self.assertEqual(bot.messenger.send_message.call_args.args[0], "Train update")

    def test_allocation_footer_survives_rewrite(self):
        bot = self.make_bot(["All aboard!"])
        message = "The 09:00 train\nAllocation: 5 coaches | toilet onboard"
        self.assertEqual(
            bot.alter_text_pub_train_style(message, unit_info="Unit 800123"),
            "The *09:00* train\nAll aboard!\nAllocation: 5 coaches | toilet onboard",
        )

    def test_outbound_calling_points_survive_rewrite(self):
        bot = self.make_bot(["All aboard!"])
        message = "The 09:00 train\nCalling at: First 09:06, Second 09:10"
        self.assertEqual(
            bot.alter_text_pub_train_style(message, outbound=True),
            "The *09:00* train\nAll aboard!\nCalling at: First 09:06, Second 09:10",
        )

    def test_outbound_falls_back_when_all_lines_mention_drinks(self):
        bot = self.make_bot(["A pint awaits!"] * 3)
        self.assertEqual(
            bot.alter_text_pub_train_style("The 09:00 train", outbound=True),
            "The *09:00* train",
        )

    def test_unchecked_service_retains_drink_rule(self):
        bot = self.make_bot(["Time for another pint!"])
        result = bot.alter_text_pub_train_style("The 09:00 train", outbound=False)
        self.assertIn("another pint", result)
        config = bot.client.models.generate_content.call_args.kwargs["config"]
        self.assertIn("you may suggest another pint or round", config.system_instruction)


if __name__ == "__main__":
    unittest.main()
