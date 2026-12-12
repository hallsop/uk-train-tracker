import os
import argparse
import logging
import random
from google.genai import types, Client
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)
from google.api_core import exceptions
from google_sheets_and_whatsapp import ServiceCoordinator
from uk_train_tracker.feed_source import FeedSource
from utils.whatsapp import WhatsappMessenger
from typing import Optional

THEMES = [
    "Victorian Steam",
    "High-Speed Rail",
    "The Grumpy Station Master",
    "The Buffet Car",
    "The Over-Excited Trainspotter",
    "Commuter Chaos",
    "Heritage Steam Lines",
    "Freight Yards",
]


class PubCrawlServiceCoordinator(ServiceCoordinator):
    def __init__(
        self,
        spreadsheet,
        sheet_name,
        whatsapp_num,
        feed: Optional[FeedSource] = None,
        messenger: Optional[WhatsappMessenger] = None,
        track_allocations: bool = False,
        debug_whatsapp_number: Optional[str] = None,
        debug_internal_state: bool = False,
    ):
        super().__init__(
            spreadsheet,
            sheet_name,
            whatsapp_num,
            feed=feed,
            messenger=messenger,
            track_allocations=track_allocations,
            debug_whatsapp_number=debug_whatsapp_number,
            debug_internal_state=debug_internal_state,
        )
        self.messenger.pre_message_processor = self.alter_text_pub_train_style
        self.seeds_used = set()
        self.client = Client(api_key=os.environ.get("GEMINI_API_KEY"))
        self.chat = None
        self.set_seed()

    def arrived_callback(self, _):
        self.send_next_train_trigger = True
        self.set_seed()

    def set_seed(self):
        available_seeds = set(range(len(THEMES))) - self.seeds_used
        if len(available_seeds) == 0:
            self.seeds_used.clear()
            available_seeds = set(range(len(THEMES)))
        self.seed = random.choice(list(available_seeds))
        self.seeds_used.add(self.seed)
        self.chat = None
        self._logger.info(f"Using theme {THEMES[self.seed]}")

    @retry(
        # Wait 2^x * 2 seconds between retries, maxing at 60 seconds
        wait=wait_exponential(multiplier=2, min=2, max=60),
        # Stop trying after 6 attempts
        stop=stop_after_attempt(6),
        # Only retry if it's a 429 (ResourceExhausted)
        retry=retry_if_exception_type(exceptions.ResourceExhausted),
    )
    def alter_text_pub_train_style(self, user_text: str):
        sys_instr = (
            f"BASE YOUR MESSAGE AROUND THIS THEME: Trains: '{THEMES[self.seed]}'. "
            "Your goal is to rewrite a train update for a group on a UK pub crawl. "
            "1. VOICE: Adopt the specific vocabulary, tone, and slang of your theme. "
            "2. CONTENT: Blend this theme with British pub culture (pints, ales, cheers). "
            "3. Use plenty of emojis, keeping to themes above"
            "4. RULES: "
            "   - The existing message should form the first part of the output and only be lightly modified if you wish. Never prepend with an intro."
            "   - Keep it short (2-3 lines max). "
            "   - NO Markdown on URLs. Keep them raw. Never add a URL if it isn't in the message"
            "   - Only bold *Time*, *Origin*, and *Destination*. Use single asterisks. "
            "   - NEVER say 'making tracks'. "
            "   - Do not start with filler words like 'Right', 'Listen up', or 'Here is'. "
            "   - Do not suggest there is a replacement bus when there isn't"
            "   - NEVER remove the number of hours/minutes a delay is, or how long it is until the next train"
            "   - Never invent a reason for a delay."
            "5. CRITICAL TIME LOGIC: "
            "   - If scheduled to depart in, or delayed by < 15 mins: Do NOT suggest more drinks. "
            "   - If scheduled to depart in, or delayed by > 20 mins: You may suggest another pint. "
            "INPUT MESSAGE:"
        )
        if not self.chat:
            self.chat = self.client.chats.create(
                model="gemini-3.5-flash-lite",
                config=types.GenerateContentConfig(
                    system_instruction=sys_instr,
                    temperature=1.1,
                    max_output_tokens=500,
                ),
            )

        response = self.chat.send_message(user_text)

        return response.text


def main():
    parser = argparse.ArgumentParser(
        description="Track UK trains with WhatsApp alerts."
    )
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
    parser.add_argument(
        "--debug_whatsapp_number",
        type=str,
        default=None,
        help=(
            "Optional WhatsApp number (reusing the same Green API "
            "instance/token) to report any ERROR-level log message to."
        ),
    )
    parser.add_argument(
        "--debug_internal_state",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Also send the full raw internal state of every tracked "
            "service to --debug_whatsapp_number whenever it changes "
            "(always logged locally regardless of this flag)."
        ),
    )
    parser.add_argument(
        "--include_allocation_data",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Enrich departure alerts with unit number/coach count/toilet "
            "info from the Allocation & Consist feed, looked up by service "
            "UID (best-effort - requires ALLOC_CONSIST_KAFKA_* creds). On "
            "by default; use --no-include_allocation_data to disable. When "
            "not using --kafka_relay_host, this opens one extra Kafka "
            "connection shared with the Darwin feed."
        ),
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    feed = None
    if args.kafka_relay_host:
        from uk_train_tracker.relay_feed import RelayFeedConsumer

        feed = RelayFeedConsumer(args.kafka_relay_host, args.kafka_relay_port)
    elif args.include_allocation_data:
        # Rail Data Marketplace only allows a single Kafka consumer
        # connection per account, so share one connection across both
        # topics rather than letting DarwinTracker and
        # AllocationConsistTracker each open their own.
        from uk_train_tracker.kafka_feed import SharedKafkaConsumer
        from uk_train_tracker.constants import DARWIN_KAFKA, ALLOC_CONSIST_KAFKA

        feed = SharedKafkaConsumer(
            topics=[DARWIN_KAFKA.TOPIC_NAME, ALLOC_CONSIST_KAFKA.TOPIC_NAME]
        )

    coordinator = PubCrawlServiceCoordinator(
        args.spreadsheet_name,
        args.sheet_name,
        args.whatsapp_number,
        feed=feed,
        track_allocations=args.include_allocation_data,
        debug_whatsapp_number=args.debug_whatsapp_number,
        debug_internal_state=args.debug_internal_state,
    )
    try:
        coordinator.run()
    finally:
        if feed is not None:
            feed.teardown()


if __name__ == "__main__":
    main()
