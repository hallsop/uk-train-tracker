import argparse
import time
import logging
import os
from datetime import datetime, timedelta
from threading import Lock
from typing import Dict, List, Optional

from uk_train_tracker.service_info import Service, ServiceGroup
from uk_train_tracker.darwin_tracker import DarwinTracker
from uk_train_tracker.allocation_consist_tracker import AllocationConsistTracker
from uk_train_tracker.allocation_consist_types import ScheduleFormation, ToiletType
from uk_train_tracker.unit_info import UnitGroup
from uk_train_tracker.feed_source import FeedSource
from utils.google_sheets import GoogleSheet
from utils.whatsapp import WhatsappMessenger, WhatsAppLogHandler
from dotenv import load_dotenv

load_dotenv()

# How many service UIDs' worth of allocation/consist data to keep cached at
# once when ``track_allocations`` is enabled, oldest evicted first.
MAX_CACHED_FORMATIONS = 500

# Safety margin before a service is treated as finished: it must be this
# long past its scheduled arrival, with no Darwin data for this long either.
FINISHED_BUFFER = timedelta(minutes=30)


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
    ):
        """
        ``feed`` and ``messenger`` can be supplied to share a single Kafka
        connection and/or WhatsApp chat with other coordinators (e.g. a
        ``UnitCoordinator``) so multiple trackers can run in parallel. If
        omitted, this coordinator creates and owns its own instances.

        If ``track_allocations`` is set, departure alerts are enriched with
        unit number/coach count/toilet info from the Allocation & Consist
        feed, looked up by the service's UID (best-effort - consist data
        may not exist yet for a given service).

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
        self._last_state_snapshot: Optional[str] = None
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

        self._formations_by_uid: Dict[str, ScheduleFormation] = {}
        self._formations_lock = Lock()
        self.allocation_tracker: Optional[AllocationConsistTracker] = None
        if track_allocations:
            self.allocation_tracker = AllocationConsistTracker(
                units=UnitGroup([]),
                formation_callback=self._on_formation,
                feed=feed,
            )
        self.send_next_train_trigger = False

    def _on_formation(self, formation: ScheduleFormation):
        """Caches every parsed consist formation by service UID, regardless
        of whether any of its units are being watched elsewhere, so
        ``_send_departure_alert`` can look one up for the service it's
        currently about to notify on."""
        with self._formations_lock:
            self._formations_by_uid[formation.uid] = formation
            if len(self._formations_by_uid) > MAX_CACHED_FORMATIONS:
                oldest_uid = next(iter(self._formations_by_uid))
                del self._formations_by_uid[oldest_uid]

    def _format_allocation_info(self, formation: ScheduleFormation) -> str:
        unit_ids = [u.unit_id for u in formation.units if u.unit_id]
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
            # Notify if delay changes by more than 2 minutes
            if abs(service.last_delay_notif_mins - delay_mins) >= 2:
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

        for service in self.services:
            if service.cancelled:
                msg = (
                    f"The {service.time} {service.start.crs} -> {service.dest.crs}\n"
                    f"{service.cancel_reason.reason_string}"
                )
                self.messenger.send_message(msg)
                to_remove.append(service)
                continue

            if service.delay_notif_mins_pending is not None:
                service.last_delay_notif_mins = service.delay_notif_mins_pending
                msg = f"The {service.time} from {service.start.name} to {service.dest.name} is now estimated at *{service.estimated_dep}*"
                if service.delay_notif_mins_pending > 0:
                    msg += f" ({service.delay_notif_mins_pending}m delay)"

                if service.late_reason:
                    msg += f"\nReason: {service.late_reason.reason_string}"

                self.messenger.send_message(msg)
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

    def _format_service_debug(self, service: TrackedService) -> str:
        """One high-level line per service, covering only state this app
        owns (resolved IDs and which alerts have been sent) - not the raw
        Darwin/station data, which is noisy and changes constantly."""

        def tick(flag):
            return "✓" if flag else "✗"

        delay = service.last_delay_notif_mins
        return (
            f"{service.date} {service.time} {service.start.crs}→{service.dest.crs}"
            f" | uid {service.uid or '-'} rid {'✓' if service.rid else '✗'}"
            f" | alerts 15m{tick(service.notified_15)} 5m{tick(service.notified_5)}"
            f" next{tick(service.notified_next)}"
            + (f" | delay alerted {delay}m" if delay else "")
        )

    def _debug_extra_state(self) -> List[str]:
        """Coordinator-level state lines; subclasses can add their own."""
        return []

    def _check_internal_state(self):
        """
        Builds a high-level snapshot of the app's own state and, if it
        differs from the last snapshot taken, logs the full snapshot
        locally (always) and sends just the per-service lines that were
        added/changed/removed to the debug WhatsApp number (only if
        ``debug_internal_state`` was enabled) - the full dump is too long
        for a WhatsApp message.
        """
        is_first_check = self._last_state_snapshot is None
        old_lines = self._last_state_snapshot.splitlines() if self._last_state_snapshot else []
        new_lines = self._debug_extra_state() + [
            self._format_service_debug(s) for s in self.services
        ]
        snapshot = "\n".join(new_lines)
        if snapshot == self._last_state_snapshot:
            return
        self._last_state_snapshot = snapshot
        self._logger.info(f"Internal state changed:\n{snapshot}")
        # Skip sending a diff on the very first check: every tracked service
        # would show up as "added", which is really just the whole state
        # dump in disguise (and can be large enough to exceed WhatsApp's
        # message length limit). Only the baseline is recorded here; later
        # changes are reported as real diffs.
        if self._debug_internal_state and self.debug_messenger is not None and not is_first_check:
            old_set, new_set = set(old_lines), set(new_lines)
            diff_lines = [f"- {line}" for line in old_lines if line not in new_set]
            diff_lines += [f"+ {line}" for line in new_lines if line not in old_set]
            if diff_lines:
                self.debug_messenger.send_message(
                    "[STATE DIFF]\n" + "\n".join(diff_lines)
                )

    def _send_departure_alert(self, service: TrackedService, mins: int):
        status = "will depart" if service.estimated_dep else "is scheduled to depart"
        msg = f"The {service.time} {service.start.name} to {service.dest.name} {status} in *{mins}* mins"

        if service.platform.number:
            msg += f" from platform {service.platform.number}"

        if service.rid and not service.notified_15:
            msg += f"\nTrack: {service.get_rtt_link()}"

        if self.allocation_tracker is not None and service.uid:
            with self._formations_lock:
                formation = self._formations_by_uid.get(service.uid)
            if formation:
                info = self._format_allocation_info(formation)
                if info:
                    msg += f"\n{info}"

        self.messenger.send_message(msg)

    def _handle_next_train(self):
        self.send_next_train_trigger = False
        next_s = self.services.get_next_service()
        if next_s and not next_s.notified_next:
            next_s.notified_next = True
            diff = next_s.scheduled_dt - datetime.now()

            if diff.total_seconds() > 0:
                hours, rem = divmod(int(diff.total_seconds() // 60), 60)
                time_str = f"{hours}h {rem}m" if hours > 0 else f"{rem}m"
                msg = f"Your next service is the {next_s.time} to {next_s.dest.name}. You have {time_str} until then."
                self.messenger.send_message(msg)

    def cleanup(self):
        self.tracker.teardown()
        if self.allocation_tracker is not None:
            self.allocation_tracker.teardown()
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
