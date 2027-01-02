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
    "Great British Railways Patriot Flag Shagger",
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

# How many recent themed lines to show Gemini so it avoids repeating them.
RECENT_LINES_TO_AVOID = 15

# A themed line opening with the same words as a recent one is retried.
OPENING_WORDS_TO_COMPARE = 2

# Lines passed through untouched below the themed line (tracking link,
# allocation info), so Gemini can't mangle them.
FOOTER_LINE = re.compile(r"^(Track:|Allocation:|Calling at:|https?://)")

OUTBOUND_DRINK_WORDS = re.compile(
    r"\b(?:drink(?:s|ing)?|pints?|ales?|beers?|ciders?|lagers?|stouts?|"
    r"booze|boozy|alcohol|cocktails?|tankards?|rounds?|barman|barmaid|"
    r"bartender|bar|last orders|tipple|toast|cheers)\b",
    re.IGNORECASE,
)

# The countdown in a next-service update. It's dropped from the update when the
# themed line gives it instead.
TIME_LEFT = re.compile(r"\s*You have (?:(\d+)h )?(\d+)m until then\.")

# A length of time ("41m", "*5* mins", "forty-one minutes", "half an hour").
# Where the update keeps its countdown, the themed line mustn't repeat it.
DURATION = re.compile(
    r"(?:\b(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|"
    r"twelve|(?:thir|four|fif|six|seven|eigh|nine)teen|"
    r"(?:twen|thir|for|fif|six|seven|eigh|nine)ty)\b\*?[\s-]*"
    r"(?:m|h|mins?|minutes?|hrs?|hours?)\b"
    r"|\b(?:half|quarter)[\s-]+(?:of[\s-]+)?an[\s-]+hour\b)",
    re.IGNORECASE,
)

# Gemini may only suggest another drink if the next departure is at least
# this many minutes away. Decided in code, as the model ignored the rule.
MIN_MINS_FOR_ANOTHER_DRINK = 20

# Attempts at a themed line before giving up (invented train class) or
# accepting it anyway (opening repeats a recent one).
MAX_REWRITE_ATTEMPTS = 3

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
    "800": "a Class 800 - exciting, it's a big train!",
    "802": "a Class 802 - exciting, it's a big train!",
}
# Added to the 800/802 note only sometimes: in every prompt, every message
# ended up about "evil Hitachi".
HITACHI_CLASSES = {"800", "802"}
HITACHI_JAB = "(You may grumble that its seats are uncomfortable - it's a Hitachi.)"
HITACHI_JAB_CHANCE = 0.3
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
        self.recent_lines = deque(maxlen=RECENT_LINES_TO_AVOID)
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
        """Minutes until the next (estimated) departure still to come.

        A train estimated for the current minute counts (as 0), so delay
        updates for a train about to leave aren't treated as "no train".
        """
        now = datetime.now()
        this_minute = now.replace(second=0, microsecond=0)
        with self.services.lock:
            upcoming = [
                s.estimated_dt for s in self.services if s.estimated_dt >= this_minute
            ]
        if not upcoming:
            return None
        return max(0, int((min(upcoming) - now).total_seconds() // 60))

    @staticmethod
    def _drinks_rule(mins: Optional[int]) -> str:
        if mins is None:
            return "Don't suggest ordering more drinks."
        if mins <= 1:
            return (
                "The train is due to leave right now. Do NOT suggest another "
                "drink, or imply there is time to spare."
            )
        if mins < MIN_MINS_FOR_ANOTHER_DRINK:
            return (
                "The next train leaves soon, so there's no "
                "time for another drink, pint or round: do NOT suggest one. "
                "Nudge them towards the train, in your own words."
            )
        return (
            "There's plenty of time before the next train, so you may suggest "
            "another pint or round."
        )

    def _debug_extra_state(self):
        return {"🎨 Pub crawl": {"Theme": THEMES[self.seed]}}

    def _send_service_message(self, msg: str, service):
        lines, unit_info = [], ""
        for line in msg.splitlines():
            match = re.fullmatch(r"\s*(Unit\s+[\d+]+)(?:\s*\|\s*(.*))?\s*", line)
            if match:
                unit_info = match.group(1)
                if match.group(2):
                    lines.append(f"Allocation: {match.group(2)}")
            else:
                lines.append(line)
        self.messenger.send_message(
            "\n".join(lines),
            processor_kwargs={"outbound": service.outbound, "unit_info": unit_info},
        )

    @retry(
        # Wait 2^x * 2 seconds between retries, maxing at 60 seconds
        wait=wait_exponential(multiplier=2, min=2, max=60),
        # Stop trying after 6 attempts
        stop=stop_after_attempt(6),
        # Only retry if it's a 429 (ResourceExhausted)
        retry=retry_if_exception_type(exceptions.ResourceExhausted),
    )
    def alter_text_pub_train_style(
        self, user_text: str, *, outbound: bool = False, unit_info: str = ""
    ):
        # Gemini only writes the themed line; the train details and footer
        # (tracking link, allocation) are assembled here so they can't be
        # mangled. Each request is stateless with a randomly picked style: a
        # persistent chat fed the model its own replies, which it copied.
        details, footer = self._split_footer(user_text)
        original = self._assemble(details, None, footer)
        style = random.choice(STYLES)
        mins = self._mins_to_next_departure()
        drinks_rule = (
            "This is the outbound journey to the first pub. Do not mention "
            "drinks, alcohol or having time to drink."
            if outbound else self._drinks_rule(mins)
        )
        unit_rule = self._unit_rule(unit_info)
        time_left = self._time_left(details)
        if time_left:
            time_rule = (
                f"Your line MUST tell the group they have {time_left}, using "
                f"exactly the words '{time_left}'. Don't state clock times, "
                "platforms or delays"
            )
            prompt_details = details
        else:
            time_rule = (
                "Don't state times, platforms, delays or countdowns (they're in "
                "the update already)"
            )
            prompt_details = self._without_durations(details)
        recent = "\n".join(f"- {m}" for m in self.recent_lines) or "- (none yet)"
        context = (
            "Use the excitement of heading to the first pub"
            if outbound
            else "Blend in British pub culture (pints, ales, rounds, last orders)"
        )
        sys_instr = (
            "You add one themed line to train updates for friends on a UK pub "
            f"crawl, in the voice of this train theme: '{THEMES[self.seed]}'. "
            f"{context} and a few fitting emojis. The update itself is sent separately, above "
            "your line.\n"
            f"STYLE FOR THIS LINE: {style}. Follow this style clearly.\n"
            "RULES:\n"
            "- Reply with ONLY your themed line (one or two short sentences). "
            "Don't repeat the train details, and no URLs.\n"
            f"- TIME: {time_rule}. Never invent reasons, buses or other facts.\n"
            "- This is WhatsApp, not Markdown: bold with ONE asterisk each side, "
            "never **double asterisks**.\n"
            f"- DRINKS: {drinks_rule}\n"
            + f"- TRAIN: {unit_rule or UNKNOWN_TRAIN_RULE}\n"
            + "- Be original. Your line must not start with the same words as "
            "any of these recent lines, and avoid reusing their phrases, "
            "insults, metaphors or emoji combinations:\n"
            f"{recent}"
        )
        allowed_classes = self._unit_classes(unit_info)
        recent_openings = {self._opening(m) for m in self.recent_lines}
        line = None
        for attempt in range(1, MAX_REWRITE_ATTEMPTS + 1):
            response = self.client.models.generate_content(
                model="gemini-3.5-flash-lite",
                contents=f"Train update:\n{prompt_details}",
                config=types.GenerateContentConfig(
                    system_instruction=sys_instr,
                    temperature=1.2,
                    max_output_tokens=300,
                ),
            )
            text = self._clean_line(response.text or "")
            if not text:
                self._logger.warning(f"Gemini returned no text for: {details!r}")
                continue
            if outbound and OUTBOUND_DRINK_WORDS.search(text):
                self._logger.warning(
                    f"Gemini mentioned drinks for an outbound journey "
                    f"(attempt {attempt}/{MAX_REWRITE_ATTEMPTS}), rejecting: {text!r}"
                )
                continue
            invented = self._invented_classes(text, allowed_classes)
            if invented:
                self._logger.warning(
                    f"Gemini invented train class(es) {invented} (attempt {attempt}/"
                    f"{MAX_REWRITE_ATTEMPTS}), rejecting: {text!r}"
                )
                continue
            echoed = set(re.findall(r"\d{1,2}:\d{2}", details)) & set(
                re.findall(r"\d{1,2}:\d{2}", text)
            )
            if echoed:
                self._logger.warning(
                    f"Gemini repeated the train details (attempt {attempt}/"
                    f"{MAX_REWRITE_ATTEMPTS}), rejecting: {text!r}"
                )
                continue
            if time_left and not re.search(
                rf"\b{time_left}\b", text.replace("*", ""), re.IGNORECASE
            ):
                self._logger.warning(
                    f"Gemini left out the time remaining (attempt {attempt}/"
                    f"{MAX_REWRITE_ATTEMPTS}), rejecting: {text!r}"
                )
                continue
            if not time_left and DURATION.search(text):
                self._logger.warning(
                    f"Gemini repeated the countdown (attempt {attempt}/"
                    f"{MAX_REWRITE_ATTEMPTS}), rejecting: {text!r}"
                )
                continue
            line = text
            if self._opening(text) not in recent_openings:
                break
            self._logger.info(
                f"Gemini line repeats a recent opening (attempt {attempt}/"
                f"{MAX_REWRITE_ATTEMPTS}): {text!r}"
            )
        if line is None:
            return original  # no usable themed line; send the plain update
        self._logger.info(
            f"Gemini line (theme={THEMES[self.seed]!r}, style={style!r}, "
            f"next departure in {mins} min, outbound={outbound}, drinks allowed="
            f"{not outbound and mins is not None and mins >= MIN_MINS_FOR_ANOTHER_DRINK}, "
            f"unit classes={allowed_classes or None}): {line}"
        )
        new_numbers = [
            n for n in self._new_numbers(user_text, line) if n not in allowed_classes
        ]
        if new_numbers:
            # Logged only (not rejected): it could be harmless, e.g. "2 pints".
            self._logger.warning(f"Gemini line has numbers not in the input: {new_numbers}")
        self.recent_lines.append(line)
        if time_left:
            details = TIME_LEFT.sub("", details)
        return self._assemble(details, line, footer)

    @staticmethod
    def _split_footer(text: str):
        """Split ``text`` into the update itself and its footer lines."""
        details, footer = [], []
        for line in text.splitlines():
            (footer if FOOTER_LINE.match(line.strip()) else details).append(line)
        return "\n".join(details).strip(), "\n".join(footer).strip()

    @staticmethod
    def _assemble(details: str, line: Optional[str], footer: str) -> str:
        # Bold the times, as WhatsApp does with single asterisks.
        details = re.sub(r"(?<![*\d])(\d{1,2}:\d{2})(?![*\d])", r"*\1*", details)
        return "\n".join(part for part in (details, line, footer) if part)

    @staticmethod
    def _without_durations(details: str) -> str:
        """``details`` minus its countdown, so Gemini has no number to echo."""
        return DURATION.sub("a little while", details)

    @staticmethod
    def _time_left(details: str) -> Optional[str]:
        """The update's countdown in words ("1 hour 5 minutes"), if it has one."""
        match = TIME_LEFT.search(details)
        if not match:
            return None
        parts = [
            f"{value} {unit}{'' if value == '1' else 's'}"
            for value, unit in zip(match.groups(), ("hour", "minute"))
            if value and value != "0"
        ]
        return " ".join(parts) or "0 minutes"

    @staticmethod
    def _clean_line(text: str) -> str:
        text = re.sub(r"https?://\S+", "", text)
        # WhatsApp bolds with single asterisks; Markdown-style **x** shows the
        # asterisks literally.
        text = re.sub(r"\*\*(.+?)\*\*", r"*\1*", text, flags=re.S)
        return " ".join(text.split())

    @staticmethod
    def _opening(text: str) -> tuple:
        words = re.findall(r"[a-z']+", text.lower())
        return tuple(words[:OPENING_WORDS_TO_COMPARE])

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
        if HITACHI_CLASSES & set(classes) and random.random() < HITACHI_JAB_CHANCE:
            notes.append(HITACHI_JAB)
        return (
            "This train is " + "; also ".join(notes) + ". Match your excitement "
            "to this (react mostly "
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
            "Use allocation data for train class/coach count/toilet "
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
