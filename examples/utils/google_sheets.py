import time
import logging
from threading import Thread
from datetime import datetime

import gspread

from uk_train_tracker.service_info import ServiceGroup, Service


class GoogleSheet:
    def __init__(
        self,
        spreadsheet_name,
        sheet_name,
        services: ServiceGroup,
        service_class=Service,
    ):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._client = gspread.service_account("service_account.json")
        self._worksheet = self._client.open(spreadsheet_name).worksheet(sheet_name)
        self._services = services
        self._service_class = service_class
        self._update_interval = 60
        self._warned_rows = set()
        self._running = True
        self._thread = Thread(target=self.sync_worker)
        self._thread.start()

    def pull(self):
        """
        Downloads the sheet and synchronizes with existing objects.
        Triggers ID resolution for services that have reached their travel date.
        """
        data = self._worksheet.get_all_records()
        with self._services.lock:
            existing_map = {s.get_id(): s for s in self._services}
            still_present = {s.get_id(): False for s in self._services}

            for item in data:
                row_id = None
                try:
                    row_id = f"{item.get('START')}_{item.get('DEST')}_{item.get('DATE')}_{item.get('TIME')}"

                    if row_id in existing_map:
                        service = existing_map[row_id]
                        still_present[row_id] = True

                        if (not service.uid or not service.rid) and service.is_today():
                            self._logger.debug(
                                f"Resolving missing IDs for today's service: {service.get_id()}"
                            )
                            old_rid = service.rid
                            service.check_for_update()
                            if service.rid != old_rid:
                                self._services.reindex_service(service, old_rid)
                    else:
                        # Check the date before building the Service, since
                        # construction scans the CIF timetable and calls
                        # LDBSVWS - too costly to repeat every sync for past
                        # (or already finished and removed) rows.
                        try:
                            service_dt = datetime.strptime(
                                f"{item.get('DATE')} {item.get('TIME')}",
                                "%d/%m/%Y %H:%M",
                            )
                        except Exception as dt_e:
                            self._warn_once(
                                row_id, f"Skipping service due to date/time parse error: {dt_e}"
                            )
                            continue
                        if service_dt <= datetime.now():
                            continue
                        self._logger.debug(
                            f"New service detected: {item.get('TIME')} {item.get('START')}->{item.get('DEST')}"
                        )
                        self._services.add_service(self._service_class.from_dict(item))
                except Exception as e:
                    self._warn_once(
                        row_id, f"Skipping row {row_id} due to error: {e}", exc_info=True
                    )
            for key, value in still_present.items():
                if not value:
                    # service removed
                    service = existing_map[key]
                    self._services.remove_service(service)

    def _warn_once(self, row_id, message, exc_info=False):
        """Logs a row warning only the first time it occurs for that row,
        since pull() runs every minute and would otherwise repeat it."""
        key = (row_id, message)
        if key in self._warned_rows:
            return
        self._warned_rows.add(key)
        self._logger.warning(message, exc_info=exc_info)

    def push(self):
        """
        Matches Service objects to the correct row in the sheet
        by checking Start/Dest/Date/Time before writing.
        """
        # Get current live state to handle inserted/deleted rows
        raw_values = self._worksheet.get_all_values()
        if not raw_values:
            self._logger.error("Error pushing: Sheet appears to be empty.")
            return

        # Build map of current sheet positions
        live_row_map = {}
        for idx, row in enumerate(raw_values[1:], start=2):
            if len(row) >= 4:
                row_key = f"{row[0]}_{row[1]}_{row[2]}_{row[3]}"
                live_row_map[row_key] = idx

        updates = []
        with self._services.lock:
            for service in self._services:
                s_id = service.get_id()
                if s_id in live_row_map:
                    row_num = live_row_map[s_id]
                    # Sheet columns: E = 4, F = 5, G = 6 (0-based: 4,5,6)
                    sheet_row = raw_values[row_num - 1]  # row_num is 1-based
                    sheet_uid = sheet_row[4] if len(sheet_row) > 4 else ""
                    sheet_rid = sheet_row[5] if len(sheet_row) > 5 else ""
                    sheet_platform = sheet_row[6] if len(sheet_row) > 6 else ""
                    local_uid = service.uid or ""
                    local_rid = service.rid or ""
                    local_platform = service.platform.number if service.platform else ""
                    # Only update if the server (sheet) value is different from the local value
                    if (
                        str(sheet_uid) != str(local_uid)
                        or str(sheet_rid) != str(local_rid)
                        or str(sheet_platform) != str(local_platform)
                    ):
                        updates.append(
                            {
                                "range": f"E{row_num}:G{row_num}",
                                "values": [
                                    [
                                        local_uid,
                                        local_rid,
                                        local_platform,
                                    ]
                                ],
                            }
                        )
                else:
                    self._logger.warning(
                        f"Service {s_id} not found in sheet (row may have been deleted/modified)."
                    )
        if updates:
            self._worksheet.batch_update(updates, value_input_option="USER_ENTERED")
            self._logger.info(
                f"Sheet updated successfully. Synced {len(updates)} rows."
            )
        else:
            self._logger.debug("No updates needed or no matching rows found.")

    def sync_worker(self):
        """
        Background thread for Google Sheets I/O.
        """

        last_sync = 0
        while self._running:
            now = time.time()
            if now - last_sync >= self._update_interval:
                try:
                    self._logger.debug("Checking for updates in Google Sheets...")
                    self.pull()
                    self.push()
                except Exception as e:
                    self._logger.exception(e)
                last_sync = time.time()
            time.sleep(1)

    def teardown(self):
        self._running = False
        self._thread.join()
        self._logger.info("Google sheets torn down successfully")
