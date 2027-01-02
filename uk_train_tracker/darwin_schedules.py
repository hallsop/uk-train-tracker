"""Remembers the schedules Darwin publishes, so services can be matched to a
UID and RID without the timetable files. Darwin sends a schedule when one is
created or changed (including very short notice trains) and doesn't repeat
it, so they're persisted to SQLite to survive restarts."""

import os
import sqlite3
import time
from datetime import date, timedelta
from threading import Lock
from typing import Optional, Tuple

# Schedules starting more than this many days in the past are deleted.
KEEP_PAST_DAYS = 2
PRUNE_INTERVAL_SECS = 3600
# Passenger calls: origin, intermediate points and destination.
CALL_TYPES = ("OR", "IP", "DT")


class DarwinScheduleStore:
    def __init__(self, path: str = "data/darwin_schedules.sqlite3"):
        self._path = path
        self._conn = None
        self._lock = Lock()
        self._last_prune = 0.0

    def _connection(self):
        """Opened on first use. Must be called with the lock held."""
        if self._conn is None:
            if os.path.dirname(self._path):
                os.makedirs(os.path.dirname(self._path), exist_ok=True)
            self._conn = sqlite3.connect(self._path, check_same_thread=False)
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS calls ("
                "rid TEXT NOT NULL, uid TEXT NOT NULL, ssd TEXT NOT NULL, "
                "seq INTEGER NOT NULL, tpl TEXT NOT NULL, ptd TEXT, "
                "updated REAL NOT NULL)"
            )
            self._conn.execute("CREATE INDEX IF NOT EXISTS calls_rid ON calls (rid)")
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS calls_departure ON calls (ssd, tpl, ptd)"
            )
        return self._conn

    def record(self, schedule: dict):
        """Stores a raw Darwin ``schedule``, replacing any with the same RID."""
        rid, uid, ssd = (schedule.get(k) for k in ("rid", "uid", "ssd"))
        if not (rid and uid and ssd):
            return
        calls = []
        if str(schedule.get("deleted", "")).lower() != "true":
            for call_type in CALL_TYPES:
                locations = schedule.get(call_type) or []
                if isinstance(locations, dict):
                    locations = [locations]
                calls.extend((call_type, location) for location in locations)
        # JSON groups calls by type; they're already in order within each.
        now = time.time()
        rows = [
            (rid, uid, ssd, seq, location["tpl"], location.get("ptd"), now)
            for seq, (_, location) in enumerate(calls)
        ]
        with self._lock:
            conn = self._connection()
            with conn:
                conn.execute("DELETE FROM calls WHERE rid = ?", (rid,))
                conn.executemany("INSERT INTO calls VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
                if now - self._last_prune > PRUNE_INTERVAL_SECS:
                    self._last_prune = now
                    cutoff = date.today() - timedelta(days=KEEP_PAST_DAYS)
                    conn.execute("DELETE FROM calls WHERE ssd < ?", (cutoff.isoformat(),))

    def find(
        self, start_tpl: str, departure_time: str, dest_tpl: str, ssd: str
    ) -> Optional[Tuple[str, str]]:
        """The (UID, RID) of a train publicly departing ``start_tpl`` at
        ``departure_time`` (HH:MM) and later calling at ``dest_tpl``."""
        with self._lock:
            return (
                self._connection()
                .execute(
                    "SELECT a.uid, a.rid FROM calls a JOIN calls b "
                    "ON b.rid = a.rid AND b.seq > a.seq "
                    "WHERE a.ssd = ? AND a.tpl = ? AND a.ptd = ? AND b.tpl = ? "
                    "ORDER BY a.updated DESC LIMIT 1",
                    (ssd, start_tpl, str(departure_time)[:5], dest_tpl),
                )
                .fetchone()
            )


DARWIN_SCHEDULES = DarwinScheduleStore()
