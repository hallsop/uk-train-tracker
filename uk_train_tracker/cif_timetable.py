import os
import logging
import shutil
import time
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional
from threading import Lock
from google.cloud import storage

from uk_train_tracker.network_rail import NetworkRailTimetable


# Local copy of the manually uploaded weekly fallback timetable.
WEEKLY_PATH = "data/timetable_weekly"


class CifTimetable:
    CHECK_INTERVAL = 60  # Seconds
    # Timetable folders for dates older than this many days are deleted.
    KEEP_PAST_DAYS = 2

    def __init__(self):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._last_gcp_check = {"full": 0, "update": 0, "weekly": 0}
        self._station_lock = Lock()
        self._station_cache = None
        self._network_rail = NetworkRailTimetable()
        # Dates we've already reported a missing full timetable for.
        self._missing_reported = set()
        for download_path in ("data/timetable_full", "data/timetable_update"):
            if os.path.isdir(download_path):
                self._prune(download_path)

    def get_target_date_from_blob(self, blob, is_update=False):
        upload_date = blob.updated
        if not is_update:
            # daily timetable is uploaded the day before
            timetable_date = upload_date + timedelta(days=1)
        else:
            # updates are same day
            timetable_date = upload_date
        return timetable_date.strftime("%Y%m%d")

    def sync_with_gcp(self, is_update=False):
        """
        Throttles GCP requests. Only allows a network check once every CHECK_INTERVAL.
        Returns the local path if the file exists (either newly downloaded or already there).
        """
        now = time.time()
        sync_type = "update" if is_update else "full"

        # Check if we've checked recently
        if now - self._last_gcp_check[sync_type] < self.CHECK_INTERVAL:
            return None

        self._last_gcp_check[sync_type] = now

        if not is_update:
            source_blob_name = os.environ.get("GCP_TIMETABLE_BLOB_NAME")
            download_path = "data/timetable_full"
        else:
            source_blob_name = os.environ.get("GCP_TIMETABLE_UPDATE_BLOB_NAME")
            download_path = "data/timetable_update"
        return self.download_file(
            source_blob_name, download_path, extract=True, is_update=is_update
        )

    def download_file(
        self, source_blob_name, download_path, extract=True, is_update=False
    ):
        try:
            blob = self._bucket().blob(source_blob_name)
            blob.reload()

            folder_date = self.get_target_date_from_blob(blob, is_update=is_update)
            target_path = os.path.join(download_path, folder_date)
            generation_marker = os.path.join(target_path, ".generation")

            if os.path.exists(target_path):
                if not is_update:
                    # Full timetable blobs are uploaded once a day and don't
                    # change afterwards, so a per-day folder existing is
                    # enough to know we have the right content.
                    return target_path
                # Update (CFA) blobs get overwritten in place multiple times
                # a day with new amendments, so only skip the download if
                # we've already fetched this exact blob generation.
                if os.path.exists(generation_marker):
                    with open(generation_marker) as f:
                        if f.read().strip() == str(blob.generation):
                            return target_path
                self._logger.info(
                    f"[GCP] Update timetable changed for {folder_date}, re-downloading..."
                )
            else:
                self._logger.info(
                    f"[GCP] New Timetable detected. Downloading for {folder_date}..."
                )

            self._download_blob(blob, target_path, extract=extract)
            self._prune(download_path)
            return target_path
        except Exception as e:
            self._logger.error(f"[GCP Error] Full download failed: {e}")
            return None

    @staticmethod
    def _bucket():
        storage_client = storage.Client.from_service_account_json(
            os.environ.get("GCP_SERVICE_ACCOUNT_FILE")
        )
        return storage_client.bucket(os.environ.get("GCP_BUCKET_NAME"))

    @staticmethod
    def _download_blob(blob, target_path, extract=True):
        """Downloads (and extracts) ``blob`` into ``target_path``, recording
        its generation. Goes via a temporary folder that's only moved into
        place once complete, so an interrupted download (e.g. a restart)
        never leaves a partial folder that looks like a cached copy."""
        tmp_path = target_path + ".partial"
        shutil.rmtree(tmp_path, ignore_errors=True)
        os.makedirs(tmp_path)
        tmp_file = os.path.join(tmp_path, os.path.basename(blob.name))
        blob.download_to_filename(tmp_file)

        if extract:
            with zipfile.ZipFile(tmp_file, "r") as zip_ref:
                zip_ref.extractall(tmp_path)
            os.remove(tmp_file)

        with open(os.path.join(tmp_path, ".generation"), "w") as f:
            f.write(str(blob.generation))

        shutil.rmtree(target_path, ignore_errors=True)
        os.rename(tmp_path, target_path)

    def _sync_weekly(self) -> Optional[Path]:
        """Fetches the weekly full timetable (a manually uploaded fallback at
        ``weekly/<daily blob name>``) if it has changed, throttled to once
        per CHECK_INTERVAL. Returns the local copy, if there is one."""
        target_path = WEEKLY_PATH
        generation_marker = os.path.join(target_path, ".generation")
        now = time.time()
        if now - self._last_gcp_check["weekly"] >= self.CHECK_INTERVAL:
            self._last_gcp_check["weekly"] = now
            blob_name = "weekly/" + os.path.basename(
                os.environ.get("GCP_TIMETABLE_BLOB_NAME") or "timetable_full.zip"
            )
            try:
                blob = self._bucket().get_blob(blob_name)
                if blob is not None:
                    current = None
                    if os.path.exists(generation_marker):
                        with open(generation_marker) as f:
                            current = f.read().strip()
                    if current != str(blob.generation):
                        self._logger.info(
                            f"[GCP] Downloading weekly timetable {blob_name} "
                            f"(uploaded {blob.updated:%Y-%m-%d %H:%M})..."
                        )
                        self._download_blob(blob, target_path)
            except Exception as e:
                self._logger.error(f"[GCP Error] Weekly download failed: {e}")
        return Path(target_path) if os.path.isdir(target_path) else None

    def _prune(self, download_path):
        cutoff = (datetime.today() - timedelta(days=self.KEEP_PAST_DAYS)).strftime("%Y%m%d")
        entries = os.listdir(download_path)
        # The newest is kept however old: it's a fallback if transfers stop.
        newest = max((e for e in entries if e.isdigit() and len(e) == 8), default=None)
        for entry in entries:
            folder = entry.removesuffix(".partial")
            if entry != newest and folder.isdigit() and len(folder) == 8 and folder < cutoff:
                shutil.rmtree(os.path.join(download_path, entry), ignore_errors=True)
                self._logger.info(f"[GCP] Removed old timetable {entry}")

    def get_timetable(self, date: datetime, update=False) -> Path:
        if date.date() != datetime.today().date():
            if update:
                return None
            # non updates can be today or tomorrow
            if date.date() != datetime.today().date() + timedelta(days=1):
                return None
        base_dir = "timetable_update" if update else "timetable_full"

        cif_path = os.path.join("data", base_dir, date.strftime("%Y%m%d"))

        if update or not os.path.exists(cif_path):
            # Update (CFA) blobs get overwritten in place multiple times a
            # day, so unlike the full timetable we must keep re-checking
            # GCP even once we already have a local copy for today (the
            # CHECK_INTERVAL throttle in sync_with_gcp keeps this cheap).
            self.sync_with_gcp(is_update=update)

        # Tomorrow's is normally only uploaded the evening before, so only
        # fall back when today's is missing.
        is_today = date.date() == datetime.today().date()
        if not update and is_today and not os.path.exists(cif_path):
            return self._fallback_timetable(date)

        # Without RDM's amendments, use Network Rail's if today's full
        # timetable is missing too.
        if update and not os.path.exists(cif_path):
            full_path = os.path.join("data", "timetable_full", date.strftime("%Y%m%d"))
            if not os.path.exists(full_path):
                backup = self._sync_network_rail()
                if backup is not None:
                    return backup

        return Path(cif_path)

    def _sync_network_rail(self) -> Optional[Path]:
        station_files = list(Path(WEEKLY_PATH).glob("*MSN.txt")) + sorted(
            Path("data/timetable_full").glob("*/*MSN.txt"), reverse=True
        )
        return self._network_rail.sync(station_files)

    def _fallback_timetable(self, date: datetime) -> Optional[Path]:
        """If today's daily full timetable hasn't arrived (e.g. the RDM file
        transfer to GCP has stopped), use Network Rail's, else the weekly
        one, else the newest daily one we have: schedule matching doesn't check dates, and RID
        lookup confirms a service actually runs. Reported once per date."""
        wanted = date.strftime("%Y%m%d")
        fallback = self._sync_network_rail()
        if fallback is not None:
            description = "the Network Rail timetable"
        elif (fallback := self._sync_weekly()) is not None:
            description = "the weekly timetable"
        else:
            download_path = "data/timetable_full"
            available = sorted(
                entry
                for entry in (
                    os.listdir(download_path) if os.path.isdir(download_path) else []
                )
                if entry.isdigit() and len(entry) == 8
            )
            fallback = Path(download_path, available[-1]) if available else None
            description = (
                f"the daily timetable for {available[-1]}" if available else None
            )
        if wanted not in self._missing_reported:
            self._missing_reported.add(wanted)
            self._logger.error(
                f"[GCP] No daily full timetable for {wanted}. Check the Rail Data "
                f"Marketplace file transfer to the GCP bucket. "
                + (f"Using {description} meanwhile." if fallback else "No fallback available.")
            )
        return fallback

    def find_service_uid(
        self, start_station, departure_time, dest_station, date: datetime, update=False
    ):
        target_time = departure_time.replace(":", "")[:4]
        start_tiploc = start_station.tiploc
        dest_tiploc = dest_station.tiploc

        cif_path = self.get_timetable(date, update)
        if cif_path is None:
            return []
        suffix = "*CFA.txt" if update else "*MCA.txt"
        cif_files = list(Path(cif_path).glob(suffix))
        if not cif_files:
            return []

        cif_file = cif_files[0]

        matching_uids = []

        # Pre-pad TIPLOCs to 7 chars (CIF standard) to avoid .strip() on every line
        # This prevents creating millions of new string objects
        s_tiploc_fixed = f"{start_tiploc:<7}"
        d_tiploc_fixed = f"{dest_tiploc:<7}"

        current_uid = None
        found_start = False  # State flag

        with open(cif_file, "r") as f:
            for line in f:
                # Fast check: If line is empty or short
                if len(line) < 2:
                    continue

                # Using startswith is readable, slicing line[:2] is slightly faster
                # checking 'B' first is a micro-optimization to avoid slicing
                if line.startswith("BS"):
                    current_uid = line[3:9]  # Keep UID raw, strip only when saving
                    found_start = False
                    continue

                # If we aren't inside a journey, skip everything else
                if current_uid is None:
                    continue

                # Determine Record Type
                rtype = line[:2]

                if rtype == "LI":
                    # LI: Tiploc [2:9], Pub Dep [29:33]
                    if not found_start:
                        if line[2:9] == s_tiploc_fixed and line[29:33] == target_time:
                            found_start = True
                    else:
                        # If we already found start, look for dest
                        if line[2:9] == d_tiploc_fixed:
                            matching_uids.append(current_uid.strip())
                            current_uid = (
                                None  # Stop processing this train, we found it
                            )

                elif rtype == "LO":
                    # LO: Tiploc [2:9], Pub Dep [15:19]
                    if not found_start:
                        if line[2:9] == s_tiploc_fixed and line[15:19] == target_time:
                            found_start = True
                    # LO is origin, so it cannot be the destination if we found start

                elif rtype == "LT":
                    # LT: Tiploc [2:9], Arr [15:19] (Time unused for simple match)
                    if found_start:
                        if line[2:9] == d_tiploc_fixed:
                            matching_uids.append(current_uid.strip())
                            current_uid = None

        return matching_uids

    def get_station(self, target_crs=None, target_tpl=None):
        """
        Parses an MSN file to find a TIPLOC for a given 3-letter CRS code (or vice versa)
        """
        if target_crs is None and target_tpl is None:
            raise AttributeError("One of CRS or TPL must be passed to this function")
        if target_crs is not None and target_tpl is not None:
            raise AttributeError(
                "Only one of CRS or TPL can be passed to this function"
            )
        target_crs = target_crs.upper() if target_crs is not None else None
        target_tpl = target_tpl.upper() if target_tpl is not None else None
        cif_path = self.get_timetable(datetime.today())
        if cif_path is None:
            return None
        suffix = "*MSN.txt"
        cif_files = list(Path(cif_path).glob(suffix))
        if not cif_files:
            return None

        tpl_to_crs, crs_to_tpl = self._station_index(cif_files[0])
        if target_crs is not None:
            return crs_to_tpl.get(target_crs)
        return tpl_to_crs.get(target_tpl)

    def _station_index(self, cif_file: Path):
        """Loads the MSN file into TIPLOC<->CRS lookups once per file, rather
        than re-reading it for every lookup (called for every Darwin
        location, so a scan per call was a major CPU cost)."""
        with self._station_lock:
            if self._station_cache is not None and self._station_cache[0] == cif_file:
                return self._station_cache[1]
            tpl_to_crs, crs_to_tpl = {}, {}
            with open(cif_file, "r") as f:
                for line in f:
                    # MSN data records start with 'A'
                    if line.startswith("A"):
                        # Slice indices based on the MSN fixed-width standard
                        tiploc = line[36:43].strip()
                        crs = line[43:46].strip()
                        # Keep the first match, as the old linear scan did.
                        tpl_to_crs.setdefault(tiploc, crs)
                        crs_to_tpl.setdefault(crs, tiploc)
            self._station_cache = (cif_file, (tpl_to_crs, crs_to_tpl))
            self._logger.info(f"Loaded {len(tpl_to_crs)} stations from {cif_file}")
            return tpl_to_crs, crs_to_tpl


CIF_TIMETABLE = CifTimetable()
