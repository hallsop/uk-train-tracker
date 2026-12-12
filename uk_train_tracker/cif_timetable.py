import os
import logging
import shutil
import time
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from google.cloud import storage


class CifTimetable:
    CHECK_INTERVAL = 60  # Seconds

    def __init__(self):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._last_gcp_check = {"full": 0, "update": 0}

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
        bucket_name = os.environ.get("GCP_BUCKET_NAME")
        service_account_path = os.environ.get("GCP_SERVICE_ACCOUNT_FILE")
        try:
            storage_client = storage.Client.from_service_account_json(
                service_account_path
            )
            bucket = storage_client.bucket(bucket_name)
            blob = bucket.blob(source_blob_name)
            blob.reload()

            folder_date = self.get_target_date_from_blob(blob, is_update=is_update)
            target_path = os.path.join(download_path, folder_date)
            destination_file = os.path.join(target_path, source_blob_name)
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
                shutil.rmtree(target_path)

            self._logger.info(
                f"[GCP] New Timetable detected. Downloading for {folder_date}..."
            )
            os.makedirs(target_path, exist_ok=True)
            blob.download_to_filename(destination_file)

            if extract:
                with zipfile.ZipFile(destination_file, "r") as zip_ref:
                    zip_ref.extractall(target_path)
                os.remove(destination_file)

            if is_update:
                with open(generation_marker, "w") as f:
                    f.write(str(blob.generation))

            return target_path
        except Exception as e:
            self._logger.error(f"[GCP Error] Full download failed: {e}")
            return None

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

        return Path(cif_path)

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

        cif_file = cif_files[0]

        with open(cif_file, "r") as f:
            for line in f:
                # MSN data records start with 'A'
                if line.startswith("A"):
                    # Slice indices based on the MSN fixed-width standard
                    tiploc = line[36:43].strip()
                    crs = line[43:46].strip()
                    if crs == target_crs:
                        return tiploc
                    if tiploc == target_tpl:
                        return crs

        return None


CIF_TIMETABLE = CifTimetable()
