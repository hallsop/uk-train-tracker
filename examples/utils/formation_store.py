import json
import logging
import os
import sqlite3
import time
from datetime import date, datetime, timedelta
from threading import Lock
from typing import Optional

from uk_train_tracker.allocation_consist_types import (
    Coach,
    ScheduleFormation,
    ToiletType,
    UnitAllocation,
)
from uk_train_tracker.darwin_types import UID

# Formations for services more than this many days in the past are deleted.
KEEP_PAST_DAYS = 2
PRUNE_INTERVAL_SECS = 3600


class FormationStore:
    """
    Persists every parsed Allocation & Consist formation to a local SQLite
    file, keyed by (UID, service date). This keeps data for services added
    to the sheet after their allocation arrived, and survives restarts.
    A UID alone can repeat on different days, so the date is part of the key.
    """

    def __init__(self, path: str):
        self._logger = logging.getLogger(self.__class__.__name__)
        if os.path.dirname(path):
            os.makedirs(os.path.dirname(path), exist_ok=True)
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._lock = Lock()
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS formations ("
                "uid TEXT NOT NULL, date TEXT NOT NULL, data TEXT NOT NULL, "
                "updated REAL NOT NULL, PRIMARY KEY (uid, date))"
            )
        self._last_prune = 0.0
        self._prune()

    @staticmethod
    def service_date(formation: ScheduleFormation) -> Optional[date]:
        """The date of the earliest allocated section, i.e. the service date."""
        times = [u.dt for u in formation.units if u.dt] or (
            [formation.dt] if formation.dt else []
        )
        return min(times).date() if times else None

    def put(self, formation: ScheduleFormation) -> Optional[date]:
        """Stores (replacing any previous) formation; returns its service date,
        or None if it has no date and so can't be stored."""
        service_date = self.service_date(formation)
        if service_date is None:
            return None
        data = json.dumps(_to_dict(formation))
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO formations VALUES (?, ?, ?, ?)",
                (str(formation.uid), service_date.isoformat(), data, time.time()),
            )
        if time.time() - self._last_prune > PRUNE_INTERVAL_SECS:
            self._prune()
        return service_date

    def get(self, uid: str, service_date: date) -> Optional[ScheduleFormation]:
        with self._lock:
            row = self._conn.execute(
                "SELECT data FROM formations WHERE uid = ? AND date = ?",
                (str(uid), service_date.isoformat()),
            ).fetchone()
        return _from_dict(uid, json.loads(row[0])) if row else None

    def _prune(self):
        self._last_prune = time.time()
        cutoff = (date.today() - timedelta(days=KEEP_PAST_DAYS)).isoformat()
        with self._lock:
            deleted = self._conn.execute(
                "DELETE FROM formations WHERE date < ?", (cutoff,)
            ).rowcount
        if deleted:
            self._logger.info(f"Pruned {deleted} formations from before {cutoff}")

    def close(self):
        with self._lock:
            self._conn.close()


def _dt_str(dt: Optional[datetime]) -> Optional[str]:
    return dt.isoformat() if dt else None


def _parse_dt(value: Optional[str]) -> Optional[datetime]:
    return datetime.fromisoformat(value) if value else None


def _to_dict(formation: ScheduleFormation) -> dict:
    return {
        "start_tpl": formation.start_tpl,
        "dest_tpl": formation.dest_tpl,
        "dt": _dt_str(formation.dt),
        "units": [
            {
                "unit_id": u.unit_id,
                "start_tpl": u.start_tpl,
                "dest_tpl": u.dest_tpl,
                "dt": _dt_str(u.dt),
                "coaches": [
                    {
                        "coach_number": c.coach_number,
                        "coach_class": c.coach_class,
                        "toilet_type": c.toilet_type.value if c.toilet_type else None,
                        "is_quiet_zone": c.is_quiet_zone,
                        "has_wheelchair_space": c.has_wheelchair_space,
                    }
                    for c in u.coaches
                ],
            }
            for u in formation.units
        ],
    }


def _from_dict(uid: str, data: dict) -> ScheduleFormation:
    return ScheduleFormation(
        uid=UID(uid),
        start_tpl=data.get("start_tpl"),
        dest_tpl=data.get("dest_tpl"),
        dt=_parse_dt(data.get("dt")),
        units=[
            UnitAllocation(
                unit_id=u["unit_id"],
                start_tpl=u.get("start_tpl"),
                dest_tpl=u.get("dest_tpl"),
                dt=_parse_dt(u.get("dt")),
                coaches=[
                    Coach(
                        coach_number=c["coach_number"],
                        coach_class=c["coach_class"],
                        toilet_type=(
                            ToiletType(c["toilet_type"]) if c.get("toilet_type") else None
                        ),
                        is_quiet_zone=c.get("is_quiet_zone", False),
                        has_wheelchair_space=c.get("has_wheelchair_space", False),
                    )
                    for c in u.get("coaches", [])
                ],
            )
            for u in data.get("units", [])
        ],
    )
