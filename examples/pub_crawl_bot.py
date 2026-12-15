import os
import argparse
import logging
import random
import re
from collections import deque
from datetime import datetime
from google.genai import types, Client
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)
from google.api_core import exceptions
from google_sheets_and_whatsapp import ServiceCoordinator, DEFAULT_FORMATION_DB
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


# One is picked at random per message so consecutive messages differ in shape.
STYLES = [
    "a single punchy exclamation",
    "a cheeky pun",
    "a mock station tannoy announcement",
    "a rhyming couplet",
    "a dramatic, over-the-top warning",
    "dry, deadpan understatement",
    "a rallying toast to the group",
    "a rhetorical question",
]

# How many recently sent messages to show Gemini so it avoids repeating them.
RECENT_MESSAGES_TO_AVOID = 5

# Gemini may only suggest another drink if the next departure is at least
# this many minutes away. Decided in code, as the model ignored the rule.
MIN_MINS_FOR_ANOTHER_DRINK = 20

# Attempts at a rewrite before falling back to the original text, if Gemini
# keeps naming a train class that isn't in the input.
MAX_REWRITE_ATTEMPTS = 2

UNKNOWN_TRAIN_RULE = (
    "The train type is unknown. Never name a train class, unit number, "
    "manufacturer or traction type (e.g. diesel, steam, electric)."
)

# How Gemini should react to each train class, ordered from least to most
# exciting. Unit numbers are CCCNNN (class + number; rarely CCNNN).
UNIT_CLASS_NOTES = {
    "165": "a Class 165 - perfectly normal for this line, nothing special",
    "166": "a Class 166 - perfectly normal for this line, nothing special",
    "158": (
        "a Class 158 - mildly exciting: comfier seats, but an older train"
    ),
    "800": (
        "a Class 800 - exciting, it's a big train! But the seats are "
        "uncomfortable and it's made by evil Hitachi"
    ),
    "802": (
        "a Class 802 - exciting, it's a big train! But the seats are "
        "uncomfortable and it's made by evil Hitachi"
    ),
}
UNKNOWN_CLASS_NOTE = (
    "a Class {cls} - never seen on this line before! This is EXTREMELY "
    "exciting, go wild about it"
)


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
        formation_db_path: str = DEFAULT_FORMATION_DB,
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
            formation_db_path=formation_db_path,
        )
        self.messenger.pre_message_processor = self.alter_text_pub_train_style
        self.seeds_used = set()
        self.client = Client(api_key=os.environ.get("GEMINI_API_KEY"))
        self.recent_messages = deque(maxlen=RECENT_MESSAGES_TO_AVOID)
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
        self._logger.info(f"Using theme {THEMES[self.seed]}")

    def _mins_to_next_departure(self) -> Optional[int]:
        """Minutes until the next (estimated) departure still to come."""
        now = datetime.now()
        with self.services.lock:
            upcoming = [s.estimated_dt for s in self.services if s.estimated_dt > now]
        if not upcoming:
            return None
        return int((min(upcoming) - now).total_seconds() // 60)

    @staticmethod
    def _drinks_rule(mins: Optional[int]) -> str:
        if mins is None:
            return "Don't suggest ordering more drinks."
        if mins < MIN_MINS_FOR_ANOTHER_DRINK:
            return (
                f"The next train leaves in about {mins} minutes: do NOT suggest "
                "buying, ordering or having another drink, pint or round. Tell "
                "them to drink up and head for the platform instead."
            )
        return (
            f"The next train is {mins} minutes away, so you may suggest "
            "another pint or round."
        )

    def _debug_extra_state(self):
        return {"🎨 Pub crawl": {"Theme": THEMES[self.seed]}}

    @retry(
        # Wait 2^x * 2 seconds between retries, maxing at 60 seconds
        wait=wait_exponential(multiplier=2, min=2, max=60),
        # Stop trying after 6 attempts
        stop=stop_after_attempt(6),
        # Only retry if it's a 429 (ResourceExhausted)
        retry=retry_if_exception_type(exceptions.ResourceExhausted),
    )
    def alter_text_pub_train_style(self, user_text: str):
        # Each message is a fresh, stateless request with a randomly picked
        # style. A persistent chat fed the model its own earlier replies,
        # which it then copied, so every message came out the same.
        style = random.choice(STYLES)
        mins = self._mins_to_next_departure()
        drinks_rule = self._drinks_rule(mins)
        unit_rule = self._unit_rule(user_text)
        recent = "\n".join(f"- {m}" for m in self.recent_messages) or "- (none yet)"
        sys_instr = (
            f"You rewrite train updates for friends on a UK pub crawl, in the voice of "
            f"this train theme: '{THEMES[self.seed]}'. Blend in British pub culture "
            "(pints, ales, rounds, last orders) and a few fitting emojis.\n"
            f"STYLE FOR THIS MESSAGE: {style}.\n"
            "RULES:\n"
            "- Begin with the input message's own first words, then the train details "
            "(lightly reworded at most), then add your themed line. No greeting or "
            "call to attention before the train details.\n"
            "- At most 2-3 short lines.\n"
            "- Keep every time, platform, delay length and countdown from the input "
            "exactly. Never add, remove or change any number (except a train class "
            "number from the TRAIN rule). Only mention a "
            "platform if the input gives one, and use exactly that number. Never "
            "invent reasons, buses or other facts.\n"
            "- Copy any URL from the input exactly, unformatted. Never add URLs.\n"
            "- This is WhatsApp, not Markdown: bold with ONE asterisk each side, "
            "like *16:00*. Never use **double asterisks**. Bold only the time, "
            "origin and destination.\n"
            f"- DRINKS: {drinks_rule}\n"
            + f"- TRAIN: {unit_rule or UNKNOWN_TRAIN_RULE}\n"
            + "- Use fresh wording: don't reuse the openings, phrases or emoji "
            "combinations from these recently sent messages:\n"
            f"{recent}"
        )
        allowed_classes = self._unit_classes(user_text)
        for attempt in range(1, MAX_REWRITE_ATTEMPTS + 1):
            response = self.client.models.generate_content(
                model="gemini-3.5-flash-lite",
                contents=user_text,
                config=types.GenerateContentConfig(
                    system_instruction=sys_instr,
                    temperature=1.2,
                    max_output_tokens=500,
                ),
            )
            text = (response.text or "").strip()
            if not text:
                self._logger.warning(f"Gemini returned no text for: {user_text!r}")
                return None  # messenger falls back to the original text
            invented = self._invented_classes(text, allowed_classes)
            if not invented:
                break
            self._logger.warning(
                f"Gemini invented train class(es) {invented} (attempt {attempt}/"
                f"{MAX_REWRITE_ATTEMPTS}), rejecting: {text!r}"
            )
        else:
            return None  # messenger falls back to the original text
        # WhatsApp bolds with single asterisks; Markdown-style **x** shows the
        # asterisks literally.
        text = re.sub(r"\*\*(.+?)\*\*", r"*\1*", text, flags=re.S)
        # Gemini sometimes drops the tracking link; put back any it lost.
        for url in re.findall(r"https?://\S+", user_text):
            if url not in text:
                text += f"\n{url}"
        self._logger.info(
            f"Gemini rewrite (theme={THEMES[self.seed]!r}, style={style!r}, "
            f"next departure in {mins} min, drinks allowed="
            f"{mins is not None and mins >= MIN_MINS_FOR_ANOTHER_DRINK}, "
            f"unit classes={self._unit_classes(user_text) or None})\n"
            f"IN: {user_text}\nOUT: {text}"
        )
        new_numbers = [
            n for n in self._new_numbers(user_text, text)
            if n not in self._unit_classes(user_text)
        ]
        if new_numbers:
            # Logged only (not rejected): it could be harmless, e.g. "2 pints".
            self._logger.warning(f"Gemini output has numbers not in the input: {new_numbers}")
        self.recent_messages.append(text)
        return text

    @staticmethod
    def _invented_classes(text: str, allowed):
        """Class numbers mentioned in ``text`` ("Class 150") not in ``allowed``."""
        found = re.findall(r"\bclass\W{0,3}(\d{2,3})\b", text, flags=re.I)
        return sorted(set(found) - set(allowed))

    @staticmethod
    def _unit_classes(text: str):
        """Class numbers of any units in an allocation line ("Unit 166207+158830")."""
        match = re.search(r"Unit ([\d+]+)", text)
        if not match:
            return []
        units = [u for u in match.group(1).split("+") if len(u) in (5, 6)]
        return list(dict.fromkeys(u[:-3] for u in units))

    @classmethod
    def _unit_rule(cls, text: str) -> Optional[str]:
        classes = cls._unit_classes(text)
        if not classes:
            return None
        known = list(UNIT_CLASS_NOTES)
        # Most exciting first: unknown classes, then by position in the table.
        classes.sort(key=lambda c: known.index(c) if c in known else len(known), reverse=True)
        notes = [UNIT_CLASS_NOTES.get(c) or UNKNOWN_CLASS_NOTE.format(cls=c) for c in classes]
        return (
            "This train is " + "; also ".join(notes) + ". Keep the unit number "
            "exactly as given, and match your excitement to this (react mostly "
            f"to the most exciting one). You may say e.g. 'Class {classes[0]}'."
        )

    @staticmethod
    def _new_numbers(original: str, rewritten: str):
        def numbers(text):
            text = re.sub(r"https?://\S+", "", text)
            return set(re.findall(r"\d+", text))

        return sorted(numbers(rewritten) - numbers(original))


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
            "Also send a diff of the app's own state (resolved IDs and "
            "alerts sent per service) to --debug_whatsapp_number whenever "
            "it changes "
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
    parser.add_argument(
        "--formation_db",
        type=str,
        default=DEFAULT_FORMATION_DB,
        help=(
            "SQLite file to persist allocation/consist data in (keyed by "
            "service UID and date), so it survives restarts and covers "
            "services added to the sheet later."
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
        formation_db_path=args.formation_db,
    )
    try:
        coordinator.run()
    finally:
        if feed is not None:
            feed.teardown()


if __name__ == "__main__":
    main()
