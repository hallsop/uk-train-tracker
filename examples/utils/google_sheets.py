import time
import logging
from threading import Thread
from datetime import datetime
from queue import Empty, Queue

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
        self._initial_pull_complete = False
        self._next_service_changes = Queue()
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
            previous_next = self._services.get_next_service()
            existing_map = {s.get_id(): s for s in self._services}
            still_present = {s.get_id(): False for s in self._services}
            added = []

            for item in data:
                row_id = None
                try:
                    row_id = f"{item.get('START')}_{item.get('DEST')}_{item.get('DATE')}_{item.get('TIME')}"

                    if row_id in existing_map:
                        service = existing_map[row_id]
                        still_present[row_id] = True
                        service.update_from_sheet(item)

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
                        service = self._service_class.from_dict(item)
                        self._services.add_service(service)
                        added.append(service)
                except Exception as e:
                    self._warn_once(
                        row_id, f"Skipping row {row_id} due to error: {e}", exc_info=True
                    )
            for key, value in still_present.items():
                if not value:
                    # service removed
                    service = existing_map[key]
                    self._services.remove_service(service)
            next_service = self._services.get_next_service()
            if (
                self._initial_pull_complete
                and previous_next is not None
                and next_service is not None
                and next_service is not previous_next
                and any(next_service is service for service in added)
            ):
                self._next_service_changes.put(next_service)
            self._initial_pull_complete = True

    def take_next_service_changes(self):
        changes = []
        while True:
            try:
                changes.append(self._next_service_changes.get_nowait())
            except Empty:
                return changes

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

        headers = {name: index for index, name in enumerate(raw_values[0])}
        required = ("START", "DEST", "DATE", "TIME", "UID", "RID", "PLATFORM")
        missing = [name for name in required if name not in headers]
        if missing:
            raise ValueError(f"Sheet is missing required columns: {', '.join(missing)}")

        live_row_map = {}
        for idx, row in enumerate(raw_values[1:], start=2):
            values = [
                row[headers[name]] if headers[name] < len(row) else ""
                for name in ("START", "DEST", "DATE", "TIME")
            ]
            live_row_map["_".join(values)] = idx

        updates = []
        with self._services.lock:
            for service in self._services:
                s_id = service.get_id()
                if s_id in live_row_map:
                    row_num = live_row_map[s_id]
                    sheet_row = raw_values[row_num - 1]  # row_num is 1-based
                    values = {
                        "UID": service.uid or "",
                        "RID": service.rid or "",
                        "PLATFORM": service.platform.number if service.platform else "",
                    }
                    for name, value in values.items():
                        col = headers[name]
                        sheet_value = sheet_row[col] if col < len(sheet_row) else ""
                        if str(sheet_value) != str(value):
                            updates.append(
                                {
                                    "range": gspread.utils.rowcol_to_a1(row_num, col + 1),
                                    "values": [[value]],
                                }
                            )
                else:
                    self._logger.warning(
                        f"Service {s_id} not found in sheet (row may have been deleted/modified)."
                    )
        if updates:
            self._worksheet.batch_update(updates, value_input_option="USER_ENTERED")
            self._logger.info(f"Sheet updated successfully. Synced {len(updates)} cells.")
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
