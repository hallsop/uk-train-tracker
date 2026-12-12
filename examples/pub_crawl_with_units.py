"""
Runs the pub crawl bot and the unit allocation tracker at the same time,
sharing a single Kafka connection via ``SharedKafkaConsumer``.

This is the recommended pattern for composing multiple coordinators: build one
``SharedKafkaConsumer`` subscribed to every topic you need, then pass it as
``feed=`` to each coordinator you want to run in parallel. Any future tracker
can be bolted on the same way.
"""

import argparse
import logging
import threading

from dotenv import load_dotenv

from uk_train_tracker.constants import DARWIN_KAFKA, ALLOC_CONSIST_KAFKA
from uk_train_tracker.kafka_feed import SharedKafkaConsumer
from pub_crawl_bot import PubCrawlServiceCoordinator
from google_sheets_and_whataspp_units import UnitCoordinator

load_dotenv()


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Track UK trains (pub crawl themed) and physical unit allocations "
            "in parallel, sharing a single Kafka connection."
        )
    )
    parser.add_argument("--service_spreadsheet_name", type=str, required=True)
    parser.add_argument("--service_sheet_name", type=str, required=True)
    parser.add_argument("--unit_spreadsheet_name", type=str, required=True)
    parser.add_argument("--unit_sheet_name", type=str, required=True)
    parser.add_argument("--whatsapp_number", type=str, required=True)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # One shared connection, subscribed to every topic any coordinator needs.
    feed = SharedKafkaConsumer(
        topics=[DARWIN_KAFKA.TOPIC_NAME, ALLOC_CONSIST_KAFKA.TOPIC_NAME]
    )

    pub_crawl = PubCrawlServiceCoordinator(
        args.service_spreadsheet_name,
        args.service_sheet_name,
        args.whatsapp_number,
        feed=feed,
    )
    units = UnitCoordinator(
        args.unit_spreadsheet_name,
        args.unit_sheet_name,
        args.whatsapp_number,
        feed=feed,
    )

    # UnitCoordinator's run loop just idles (its work happens via Kafka
    # callbacks), so it can safely live on a daemon thread. The pub crawl
    # bot's run loop does the periodic departure/delay checks, so it's kept
    # on the main thread to receive Ctrl+C directly.
    units_thread = threading.Thread(target=units.run, daemon=True)
    units_thread.start()

    try:
        pub_crawl.run()  # Blocks until Ctrl+C; handles its own cleanup.
    finally:
        units.cleanup()
        feed.teardown()


if __name__ == "__main__":
    main()
