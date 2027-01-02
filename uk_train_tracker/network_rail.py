"""Backup timetable from Network Rail's SCHEDULE feed, independent of the Rail
Data Marketplace file transfer.

Builds a folder shaped like an RDM timetable: the weekly full extract as
``*MCA.txt``, the daily updates published since as ``*CFA.txt``, and a
``*MSN.txt`` station file.
"""

import gzip
import logging
import os
import shutil
import time
from datetime import datetime
from pathlib import Path
from threading import Lock
from typing import Optional

import requests

URL = "https://publicdatafeeds.networkrail.co.uk/ntrod/CifFileAuthenticate"
REQUEST_TIMEOUT = 60  # seconds without data, not a limit on the whole download
DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")


def extract_date(path: Path):
    """The date a CIF extract was made, from its ``HD`` header record."""
    with open(path, "r") as f:
        header = f.readline()
    if not header.startswith("HD"):
        raise ValueError(f"{path} is not a CIF file")
    return datetime.strptime(header[22:28], "%d%m%y").date()


class NetworkRailTimetable:
    CHECK_INTERVAL = 3 * 60 * 60  # Seconds
    # A new full extract is published weekly.
    MAX_FULL_AGE_DAYS = 7

    def __init__(self, path="data/timetable_network_rail"):
        self._logger = logging.getLogger(self.__class__.__name__)
        self.path = Path(path)
        self._full = self.path / "network_rail_MCA.txt"
        self._updates = self.path / "network_rail_CFA.txt"
        self._stations = self.path / "network_rail_MSN.txt"
        self._last_check = 0
        self._lock = Lock()

    def sync(self, station_files=()) -> Optional[Path]:
        """Refreshes the files if due. Returns their folder if there's a full
        timetable to use, else None. ``station_files`` are RDM MSN files to
        prefer over building one from the CIF, newest first."""
        # Don't make other threads wait for a download already in progress.
        if self._lock.acquire(blocking=False):
            try:
                self._refresh(station_files)
            except Exception as e:
                self._logger.error(f"[Network Rail] Timetable download failed: {e}")
            finally:
                self._lock.release()
        ready = self._full.exists() and self._stations.exists()
        return self.path if ready else None

    def _refresh(self, station_files):
        username = os.environ.get("NETWORK_RAIL_USERNAME")
        password = os.environ.get("NETWORK_RAIL_PASSWORD")
        if not username or not password:
            return
        now = time.time()
        if now - self._last_check < self.CHECK_INTERVAL:
            return
        self._last_check = now
        self.path.mkdir(parents=True, exist_ok=True)
        auth = (username, password)
        today = datetime.today().date()

        if (
            not self._full.exists()
            or (today - extract_date(self._full)).days > self.MAX_FULL_AGE_DAYS
        ):
            self._logger.info("[Network Rail] Downloading full timetable...")
            self._download(
                auth, "CIF_ALL_FULL_DAILY", "toc-full.CIF.gz", self._full
            )

        if not self._stations.exists():
            self._build_stations(station_files)

        self._refresh_updates(auth)

    def _download(self, auth, file_type, day, target: Path):
        """Downloads and decompresses one file, only replacing ``target`` once
        it's complete and has a valid header."""
        compressed = target.with_name(target.name + ".gz.partial")
        partial = target.with_name(target.name + ".partial")
        try:
            with requests.get(
                URL,
                params={"type": file_type, "day": day},
                auth=auth,
                stream=True,
                timeout=REQUEST_TIMEOUT,
            ) as response:
                response.raise_for_status()
                with open(compressed, "wb") as f:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
            with gzip.open(compressed, "rb") as source, open(partial, "wb") as f:
                shutil.copyfileobj(source, f)
            extract_date(partial)
            os.replace(partial, target)
        finally:
            compressed.unlink(missing_ok=True)
            partial.unlink(missing_ok=True)

    def _refresh_updates(self, auth):
        """Joins the updates made since the full extract, oldest first. Each
        weekday's file is overwritten a week later, so all seven are fetched
        and filtered on the date in their header."""
        full_date = extract_date(self._full)
        updates = []
        downloads = []
        failed = False
        for day in DAYS:
            target = self.path / f"update_{day}.cif"
            downloads.append(target)
            try:
                self._download(
                    auth, "CIF_ALL_UPDATE_DAILY", f"toc-update-{day}.CIF.gz", target
                )
            except Exception as e:
                failed = True
                self._logger.warning(f"[Network Rail] No {day} update: {e}")
            if target.exists() and extract_date(target) > full_date:
                updates.append((extract_date(target), target))

        partial = self._updates.with_name(self._updates.name + ".partial")
        with open(partial, "wb") as combined:
            for _, update in sorted(updates):
                with open(update, "rb") as f:
                    shutil.copyfileobj(f, combined)
        os.replace(partial, self._updates)
        # Keep the copies if a download failed, to use again next time.
        if not failed:
            for download in downloads:
                download.unlink(missing_ok=True)
        self._logger.info(
            f"[Network Rail] Timetable of {full_date} with {len(updates)} daily "
            f"updates ready."
        )

    def _build_stations(self, station_files):
        partial = self._stations.with_name(self._stations.name + ".partial")
        existing = next(iter(station_files), None)
        if existing is not None:
            shutil.copyfile(existing, partial)
        else:
            # TI records: TIPLOC [2:9], CRS [53:56]. Written in the MSN
            # columns: TIPLOC [36:43], CRS [43:46].
            with open(self._full, "r") as source, open(partial, "w") as f:
                for line in source:
                    if line.startswith("BS"):  # All TI records come first
                        break
                    if line.startswith("TI") and line[53:56].strip():
                        f.write(f"{'A':<36}{line[2:9]}{line[53:56]}\n")
        os.replace(partial, self._stations)
