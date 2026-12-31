import argparse
import time
import logging
import os
from datetime import datetime, time as clock_time, timedelta
from typing import Dict, List, Optional

from uk_train_tracker.service_info import Service, ServiceGroup
from uk_train_tracker.darwin_tracker import DarwinTracker
from uk_train_tracker.allocation_consist_tracker import AllocationConsistTracker
from uk_train_tracker.allocation_consist_types import ScheduleFormation, ToiletType
from uk_train_tracker.unit_info import UnitGroup
from uk_train_tracker.feed_source import FeedSource
from utils.google_sheets import GoogleSheet
from utils.whatsapp import WhatsappMessenger, WhatsAppLogHandler
from utils.formation_store import FormationStore
from dotenv import load_dotenv

load_dotenv()

# Where allocation/consist data is persisted when ``track_allocations`` is on.
DEFAULT_FORMATION_DB = "data/formations/formations.sqlite3"

# Safety margin before a service is treated as finished: it must be this
# long past its scheduled arrival, with no Darwin data for this long either.
FINISHED_BUFFER = timedelta(minutes=30)

# Delay (mins) that triggers the first alert, and the further change needed
# before alerting again.
DELAY_FIRST_ALERT_MINS = 2
DELAY_REALERT_MINS = 5


class TrackedService(Service):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.last_delay_notif_mins: Optional[int] = None
        self.delay_notif_mins_pending: Optional[int] = None
        self.notified_15: bool = False
        self.notified_5: bool = False
        self.notified_next: bool = False

    @property
    def scheduled_dt(self) -> datetime:
        return datetime.strptime(f"{self.date} {self.time}", "%d/%m/%Y %H:%M")

    @property
    def estimated_dt(self) -> datetime:
        # Fallback to scheduled time if estimated isn't available yet
        time_str = self.estimated_dep if self.estimated_dep else self.time
        return datetime.strptime(f"{self.date} {time_str}", "%d/%m/%Y %H:%M")


class ServiceCoordinator:
    def __init__(
        self,
        spreadsheet: str,
        sheet_name: str,
        whatsapp_num: str,
        feed: Optional[FeedSource] = None,
        messenger: Optional[WhatsappMessenger] = None,
        track_allocations: bool = False,
        debug_whatsapp_number: Optional[str] = None,
        debug_internal_state: bool = False,
        formation_db_path: str = DEFAULT_FORMATION_DB,
    ):
        """
        ``feed`` and ``messenger`` can be supplied to share a single Kafka
        connection and/or WhatsApp chat with other coordinators (e.g. a
        ``UnitCoordinator``) so multiple trackers can run in parallel. If
        omitted, this coordinator creates and owns its own instances.

        If ``track_allocations`` is set, departure alerts are enriched with
        unit number/coach count/toilet info from the Allocation & Consist
        feed, looked up by the service's UID and date (best-effort - consist
        data may not exist yet for a given service). Every formation seen is
        persisted to ``formation_db_path`` so services added later, or after
        a restart, can still be matched.

        If ``debug_whatsapp_number`` is set, a second WhatsApp chat (reusing
        the same Green API instance/token) is used to report any ERROR-level
        log record raised anywhere in the process. If ``debug_internal_state``
        is also set, a high-level summary of the app's own state (resolved
        IDs and alerts sent per service) is sent to that same number as a
        diff whenever it changes (it is always logged locally on change
        regardless of this flag).
        """
        self._logger = logging.getLogger(self.__class__.__name__)
        self._owns_messenger = messenger is None
        self.services: ServiceGroup = ServiceGroup([])
        self.sheet = GoogleSheet(
            spreadsheet_name=spreadsheet,
            sheet_name=sheet_name,
            services=self.services,
            service_class=TrackedService,
        )
        self.messenger = messenger or WhatsappMessenger(
            instance_id=os.environ.get("WHATSAPP_INSTANCE_ID"),
            api_token=os.environ.get("WHATSAPP_API_TOKEN"),
            target_number=whatsapp_num,
        )

        self.debug_messenger: Optional[WhatsappMessenger] = None
        self._debug_log_handler: Optional[WhatsAppLogHandler] = None
        self._debug_internal_state = debug_internal_state
        self._last_debug_state: Optional[Dict[str, Dict[str, str]]] = None
        if debug_whatsapp_number:
            self.debug_messenger = WhatsappMessenger(
                instance_id=os.environ.get("WHATSAPP_INSTANCE_ID"),
                api_token=os.environ.get("WHATSAPP_API_TOKEN"),
                target_number=debug_whatsapp_number,
            )
            self._debug_log_handler = WhatsAppLogHandler(self.debug_messenger)
            logging.getLogger().addHandler(self._debug_log_handler)

        self.tracker = DarwinTracker(
            self.services,
            time_change_callback=self.time_change_callback,
            arrived_callback=self.arrived_callback,
            feed=feed,
        )

        self.formation_store: Optional[FormationStore] = None
        self.allocation_tracker: Optional[AllocationConsistTracker] = None
        if track_allocations:
            self.formation_store = FormationStore(formation_db_path)
            self.allocation_tracker = AllocationConsistTracker(
                units=UnitGroup([]),
                formation_callback=self._on_formation,
                feed=feed,
            )
        self.send_next_train_trigger = False

    def _on_formation(self, formation: ScheduleFormation):
        """Persists every parsed consist formation by service UID and date,
        regardless of whether any of its units are being watched elsewhere,
        so ``_send_departure_alert`` can look one up for the service it's
        currently about to notify on."""
        service_date = self.formation_store.put(formation)
        with self.services.lock:
            tracked = any(
                s.uid == formation.uid and s.scheduled_dt.date() == service_date
                for s in self.services
            )
        if tracked:
            sections = "; ".join(
                f"{u.unit_id} {u.start_tpl}→{u.dest_tpl} "
                f"{u.dt.strftime('%H:%M') if u.dt else '?'}"
                for u in formation.units
            ) or "no units"
            self._logger.info(
                f"Allocation for tracked service {formation.uid} on "
                f"{service_date}: {sections}"
            )

    def _get_formation(self, service: TrackedService) -> Optional[ScheduleFormation]:
        if self.formation_store is None or not service.uid:
            return None
        try:
            return self.formation_store.get(service.uid, service.scheduled_dt.date())
        except Exception as e:
            self._logger.warning(f"Formation lookup failed for {service.uid}: {e}")
            return None

    def _format_allocation_info(self, formation: ScheduleFormation) -> str:
        # The same unit can be listed once per journey section; show it once.
        unit_ids = list(dict.fromkeys(u.unit_id for u in formation.units if u.unit_id))
        if not unit_ids:
            return ""
        coach_count = sum(len(u.coaches) for u in formation.units)
        toilet_types = {
            c.toilet_type for u in formation.units for c in u.coaches if c.toilet_type
        }

        parts = [f"Unit {'+'.join(unit_ids)}"]
        if coach_count:
            parts.append(f"{coach_count} coaches")
        if ToiletType.ACCESSIBLE in toilet_types:
            parts.append("♿ accessible toilet")
        elif ToiletType.STANDARD in toilet_types:
            parts.append("🚻 toilet onboard")
        elif toilet_types == {ToiletType.UNAVAILABLE}:
            parts.append("no toilet")

        return " | ".join(parts)

    def time_change_callback(self, service: TrackedService):
        delay_mins = int(
            (service.estimated_dt - service.scheduled_dt).total_seconds() / 60
        )

        if delay_mins > 0 and service.last_delay_notif_mins is None:
            service.last_delay_notif_mins = 0

        if service.last_delay_notif_mins is not None:
            # A train sitting late at the platform slips a minute or two at a
            # time, so once a delay has been alerted, only re-alert on a
            # bigger change.
            threshold = (
                DELAY_FIRST_ALERT_MINS
                if service.last_delay_notif_mins == 0
                else DELAY_REALERT_MINS
            )
            if abs(service.last_delay_notif_mins - delay_mins) >= threshold:
                service.delay_notif_mins_pending = delay_mins

    def arrived_callback(self, _):
        self.send_next_train_trigger = True

    def run(self):
        self._logger.info(
            f"Tracking {len(self.services)} services. Press Ctrl+C to exit."
        )
        try:
            while True:
                with self.services.lock:
                    self._process_updates()
                time.sleep(1)
        except KeyboardInterrupt:
            self._logger.info("\nShutting down tracker...")
        except Exception as e:
            self._logger.exception(e)
        finally:
            self.cleanup()

    def _process_updates(self):
        now = datetime.now()
        # Track which services we need to remove after the loop
        to_remove = []

        for service in self.sheet.take_next_service_changes():
            self._notify_next_service_changed(service, now)

        for service in self.services:
            if service.cancelled:
                msg = (
                    f"The {service.time} {service.start.crs} -> {service.dest.crs}\n"
                    f"{service.cancel_reason.reason_string}"
                )
                self._send_service_message(msg, service)
                to_remove.append(service)
                continue

            if service.delay_notif_mins_pending is not None:
                service.last_delay_notif_mins = service.delay_notif_mins_pending
                msg = f"The {service.time} from {service.start.name} to {service.dest.name} is now estimated at *{service.estimated_dep}*"
                if service.delay_notif_mins_pending > 0:
                    msg += f" ({service.delay_notif_mins_pending}m delay)"

                if service.late_reason:
                    msg += f"\nReason: {service.late_reason.reason_string}"

                self._send_service_message(msg, service)
                service.delay_notif_mins_pending = None

            est_dep = service.estimated_dt
            remaining = (est_dep - now).total_seconds() / 60

            if 0 < remaining <= 15 and not service.notified_15:
                self._send_departure_alert(service, round(remaining))
                service.notified_15 = True

            if 0 < remaining <= 5 and not service.notified_5:
                self._send_departure_alert(service, round(remaining))
                service.notified_5 = True

            if service.arrived:
                to_remove.append(service)
            elif self._is_finished(service, now):
                # Darwin never reported the arrival (e.g. feed outage), so
                # treat it as arrived to move on to the next train.
                self._logger.info(
                    f"Service {service.get_id()} is past its scheduled arrival "
                    "with no recent Darwin data; treating as finished."
                )
                self.arrived_callback(service)
                to_remove.append(service)

        if self.send_next_train_trigger:
            self._handle_next_train()

        for service in to_remove:
            self.services.remove_service(service)

        self._check_internal_state()

    def _scheduled_end(self, service: TrackedService) -> datetime:
        """Scheduled arrival at this leg's destination, from the stop list.
        Falls back to the scheduled departure if it isn't known."""
        stop = service.get_stop_details(service.dest) if service.service_details else None
        for key in ("sta", "std"):
            value = (stop or {}).get(key)
            if not value:
                continue
            try:
                return datetime.fromisoformat(value).replace(tzinfo=None)
            except ValueError:
                pass
            try:
                end = datetime.strptime(f"{service.date} {value[:5]}", "%d/%m/%Y %H:%M")
                # Arrival after midnight
                return end + timedelta(days=1) if end < service.scheduled_dt else end
            except ValueError:
                pass
        return service.scheduled_dt

    def _is_finished(self, service: TrackedService, now: datetime) -> bool:
        """A service is finished once its scheduled arrival plus a safety
        buffer has passed, unless Darwin is still sending data for it."""
        if now < self._scheduled_end(service) + FINISHED_BUFFER:
            return False
        last = service.last_darwin_update
        if last is not None and time.time() - last < FINISHED_BUFFER.total_seconds():
            return False
        return True

    def _service_state(self, service: TrackedService) -> Dict[str, str]:
        """High-level state this app owns for one service (resolved IDs,
        alerts sent, allocation, when it'll be treated as finished) - not
        the raw Darwin/station data, which is noisy and changes constantly.
        Values that change every second (e.g. time since the last Darwin
        message) are left out, as they'd trigger a diff every loop."""

        def tick(flag):
            return "✅" if flag else "❌"

        state = {
            "🆔 UID": service.uid or "-",
            "🔗 RID": tick(service.rid),
            "📡 Darwin data": tick(service.last_darwin_update is not None),
            "🧭 Outbound": tick(service.outbound),
            "🔔 Alerts": (
                f"15m{tick(service.notified_15)} 5m{tick(service.notified_5)} "
                f"next{tick(service.notified_next)}"
            ),
        }
        platform = service.platform.number if service.platform else None
        if platform and service.platform.platsup:
            platform += " (hidden from public)"
        state["🛤️ Platform"] = platform or "-"
        state.update(self._darwin_state(service))
        if service.last_delay_notif_mins:
            state["⏱️ Delay alerted"] = f"{service.last_delay_notif_mins}m"
        if self.allocation_tracker is not None and service.uid:
            formation = self._get_formation(service)
            info = self._format_allocation_info(formation) if formation else ""
            state["🚃 Allocation"] = info.replace(" | ", ", ") if info else "none yet"
        state["🏁 Finished after"] = (
            self._scheduled_end(service) + FINISHED_BUFFER
        ).strftime("%H:%M")
        return state

    @staticmethod
    def _darwin_state(service: TrackedService) -> Dict[str, str]:
        """Darwin info we act on for this service's start/destination,
        only included once set so normal services stay compact."""

        def reason(r):
            return (r.reason_string or r.reason_code) if r else None

        state = {}
        if service.estimated_dep:
            state["⏰ Expected departure"] = str(service.estimated_dep)
        if service.departed:
            state["🚦 Departed"] = "✅"
        if service.arrived:
            state["🏁 Arrived"] = "✅"
        if service.cancelled:
            state["❌ Cancelled"] = reason(service.cancel_reason) or "✅"
        if service.late_reason:
            state["⚠️ Delay reason"] = reason(service.late_reason)
        if service.diverted_reason:
            state["🔀 Diverted"] = reason(service.diverted_reason)
        if service.deleted:
            state["🗑️ Deleted"] = "✅"
        return state

    def _debug_extra_state(self) -> Dict[str, Dict[str, str]]:
        """Coordinator-level state entries; subclasses can add their own."""
        return {}

    def _debug_state(self) -> Dict[str, Dict[str, str]]:
        state = self._debug_extra_state()
        for service in self.services:
            key = (
                f"🚆 {service.date[:5]} {service.time} "
                f"{service.start.crs}→{service.dest.crs}"
            )
            state[key] = self._service_state(service)
        return state

    @staticmethod
    def _render_state(key: str, fields: Dict[str, str]) -> str:
        return key + "".join(f"\n   {k}: {v}" for k, v in fields.items())

    def _check_internal_state(self):
        """
        Builds a high-level snapshot of the app's own state and, if it
        differs from the last snapshot taken, logs it locally (always) and
        sends what was added/changed/removed to the debug WhatsApp number
        (only if ``debug_internal_state`` was enabled).
        """
        old = self._last_debug_state
        new = self._debug_state()
        if new == old:
            return
        self._last_debug_state = new
        self._logger.info(
            "Internal state changed:\n"
            + "\n".join(self._render_state(k, v) for k, v in new.items())
        )
        # Skip the very first check: everything would show up as "added",
        # i.e. a full state dump. Later changes are reported as diffs.
        if old is None or not self._debug_internal_state or self.debug_messenger is None:
            return
        lines = []
        for key, fields in new.items():
            if key not in old:
                lines.append("➕ " + self._render_state(key, fields))
            elif fields != old[key]:
                lines.append(f"✏️ {key}")
                for label in list(old[key]) + [l for l in fields if l not in old[key]]:
                    before, after = old[key].get(label), fields.get(label)
                    if before != after:
                        lines.append(f"   {label}: {before or '-'} → {after or '-'}")
        for key in old:
            if key not in new:
                lines.append(f"➖ {key}")
        if lines:
            self.debug_messenger.send_message("🛠️ *State changed*\n" + "\n".join(lines))

    def _send_service_message(self, msg: str, service: TrackedService):
        self.messenger.send_message(msg)

    def _notify_next_service_changed(self, service: TrackedService, now: datetime):
        if self.services.get_next_service() is not service:
            self._logger.info("Next-service change skipped: service is no longer next")
            return
        if service.outbound:
            self._logger.info(
                f"Next-service change skipped: {service.get_id()} is outbound"
            )
            return
        if service.cancelled or service.scheduled_dt <= now:
            self._logger.info(
                f"Next-service change skipped: {service.get_id()} is cancelled or past"
            )
            return
        minutes = int((service.scheduled_dt - now).total_seconds() // 60)
        hours, minutes = divmod(minutes, 60)
        time_str = f"{hours}h {minutes}m" if hours else f"{minutes}m"
        msg = (
            f"Your next service has changed: the {service.time} from "
            f"{service.start.name} to {service.dest.name}. "
            f"You have {time_str} until then."
        )
        self._send_service_message(msg, service)
        service.notified_next = True

    def _outbound_calling_points(self, service: TrackedService) -> str:
        locations = service.service_details or []

        def matches(location, station):
            return bool(
                (station.tiploc and location.get("tiploc") == station.tiploc)
                or (station.crs and location.get("crs") == station.crs)
            )

        start = next(
            (i for i, location in enumerate(locations) if matches(location, service.start)),
            None,
        )
        end = next(
            (i for i, location in enumerate(locations)
             if start is not None and i > start and matches(location, service.dest)),
            None,
        )
        if start is None or end is None:
            self._logger.warning(
                f"Cannot show outbound calling points for {service.get_id()}: "
                "service locations or journey endpoints unavailable"
            )
            return ""

        stops = []
        for location in locations[start + 1:end]:
            if location.get("isPass") or location.get("isOperational"):
                continue
            name = location.get("locationName") or location.get("crs") or location.get("tiploc")
            value = next(
                (location.get(key) for key in ("sta", "std")
                 if location.get(key) and location.get(f"{key}Specified", True)),
                None,
            )
            if not name or not value:
                self._logger.warning(
                    f"Missing outbound calling point name or time for {service.get_id()}: "
                    f"{location.get('tiploc') or location.get('crs') or 'unknown'}"
                )
                continue
            if not isinstance(value, str):
                self._logger.warning(
                    f"Invalid outbound calling point time for {service.get_id()}: {value!r}"
                )
                continue
            try:
                time_value = datetime.fromisoformat(value).strftime("%H:%M")
            except ValueError:
                try:
                    time_value = clock_time.fromisoformat(value).strftime("%H:%M")
                except ValueError:
                    self._logger.warning(
                        f"Invalid outbound calling point time for {service.get_id()}: {value!r}"
                    )
                    continue
            stops.append(f"{name} {time_value}")
        return "Calling at: " + ", ".join(stops) if stops else ""

    def _send_departure_alert(self, service: TrackedService, mins: int):
        status = "will depart" if service.estimated_dep else "is scheduled to depart"
        msg = f"The {service.time} {service.start.name} to {service.dest.name} {status} in *{mins}* mins"

        if service.platform.number:
            msg += f" from platform {service.platform.number}"

        if service.rid and not service.notified_15:
            msg += f"\nTrack: {service.get_rtt_link()}"

        if service.outbound and not service.notified_15:
            calling_points = self._outbound_calling_points(service)
            if calling_points:
                msg += f"\n{calling_points}"

        if self.allocation_tracker is not None and service.uid:
            formation = self._get_formation(service)
            if formation:
                info = self._format_allocation_info(formation)
                if info:
                    msg += f"\n{info}"

        self._send_service_message(msg, service)

    def _handle_next_train(self):
        self.send_next_train_trigger = False
        next_s = self.services.get_next_service()
        if next_s is None:
            self._logger.info("Next-train message skipped: no services left")
            return
        if next_s.outbound:
            self._logger.info(
                f"Next-train message skipped: {next_s.get_id()} is outbound"
            )
            return
        if next_s.notified_next:
            self._logger.info(
                f"Next-train message skipped: already sent for {next_s.get_id()}"
            )
            return
        next_s.notified_next = True
        diff = next_s.scheduled_dt - datetime.now()

        if diff.total_seconds() > 0:
            hours, rem = divmod(int(diff.total_seconds() // 60), 60)
            time_str = f"{hours}h {rem}m" if hours > 0 else f"{rem}m"
            self._logger.info(
                f"Next-train message for {next_s.get_id()} ({next_s.time} "
                f"{next_s.start.crs}→{next_s.dest.crs}), {time_str} away"
            )
            msg = f"Your next service is the {next_s.time} to {next_s.dest.name}. You have {time_str} until then."
            self._send_service_message(msg, next_s)
        else:
            self._logger.info(
                f"Next-train message skipped: {next_s.get_id()} was due at "
                f"{next_s.time}, already past"
            )

    def cleanup(self):
        self.tracker.teardown()
        if self.allocation_tracker is not None:
            self.allocation_tracker.teardown()
        if self.formation_store is not None:
            self.formation_store.close()
        self.sheet.teardown()
        if self._owns_messenger:
            self.messenger.teardown()
        if self.debug_messenger is not None:
            if self._debug_log_handler is not None:
                logging.getLogger().removeHandler(self._debug_log_handler)
            self.debug_messenger.teardown()


def main():
    parser = argparse.ArgumentParser(
        description="Track UK trains with WhatsApp alerts."
    )
    parser.add_argument("--spreadsheet_name", type=str, required=True)
    parser.add_argument("--sheet_name", type=str, required=True)
    parser.add_argument("--whatsapp_number", type=str, required=True)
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
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    coordinator = ServiceCoordinator(
        args.spreadsheet_name,
        args.sheet_name,
        args.whatsapp_number,
        debug_whatsapp_number=args.debug_whatsapp_number,
        debug_internal_state=args.debug_internal_state,
    )
    coordinator.run()


if __name__ == "__main__":
    main()
