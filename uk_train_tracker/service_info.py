import logging
from typing import List, Dict, Optional
from datetime import datetime
from threading import RLock

from uk_train_tracker.cif_timetable import CIF_TIMETABLE
from uk_train_tracker.darwin_schedules import DARWIN_SCHEDULES
from uk_train_tracker.ldbsvws import find_service_details, find_service_rid
from uk_train_tracker.darwin_types import (
    Station,
    CancelReason,
    LateReason,
    DivertedReason,
    DarwinTime,
    UID,
    RID,
    Platform,
)


class Service:
    def __init__(
        self,
        start: Station,
        dest: Station,
        date: datetime,
        time: DarwinTime,
        service_id: Optional[str] = None,
        uid: Optional[UID] = None,
        rid: Optional[RID] = None,
        platform: Optional[str] = None,
        outbound: bool = False,
    ):
        self.start = start
        self.dest = dest
        self.outbound = outbound
        self._date = date
        self.time = time
        self.service_id = service_id
        if uid:
            self.uid = uid
            if not rid:
                self.rid = self._resolve_rid(self.uid)
            else:
                self.rid = rid
        else:
            self.uid, self.rid = self._resolve_uid_rid()

        self.service_details = find_service_details(self.rid) if self.rid else []

        if not self.service_details:
            self.platform: Platform = Platform(platform)
        else:
            self.platform: Platform = Platform(
                self.get_stop_details(self.start).get("platform", None)
            )

        self.estimated_dep = None
        self.departed = False
        self.arrived = False
        self.cancelled = False
        self.cancel_reason: Optional[CancelReason] = None
        self.late_reason: Optional[LateReason] = None
        self.diverted_reason: Optional[DivertedReason] = None
        self.deleted = False
        # time.time() of the last Darwin message received for this service's RID
        self.last_darwin_update: Optional[float] = None

    @classmethod
    def from_dict(cls, data: Dict):
        start = Station.from_crs(data["START"])
        dest = Station.from_crs(data["DEST"])
        date = datetime.strptime(data["DATE"], "%d/%m/%Y")
        time = DarwinTime(data["TIME"])
        # Sheet cells can hold the literal text "None" from an older buggy
        # write (or a user clearing the cell to that text); treat it the
        # same as blank so it doesn't get stuck/re-written forever.
        uid_value = data.get("UID")
        uid = UID(uid_value) if uid_value and str(uid_value) != "None" else None
        rid_value = data.get("RID")
        rid = RID(rid_value) if rid_value and str(rid_value) != "None" else None
        platform = data.get("PLATFORM", None)
        return cls(
            start=start,
            dest=dest,
            date=date,
            time=time,
            uid=uid,
            rid=rid,
            platform=platform,
            outbound=cls._parse_outbound(data.get("OUTBOUND")),
        )

    @staticmethod
    def _parse_outbound(value) -> bool:
        if value is True or (isinstance(value, str) and value.strip().upper() == "TRUE"):
            return True
        if value is None or value is False or (
            isinstance(value, str) and value.strip().upper() in ("", "FALSE")
        ):
            return False
        raise ValueError(f"Invalid OUTBOUND checkbox value: {value!r}")

    def update_from_sheet(self, data: Dict):
        self.outbound = self._parse_outbound(data.get("OUTBOUND"))

    def is_today(self):
        return datetime.now().strftime("%d/%m/%Y") == self.date

    def get_id(self):
        """Returns a unique identifier for this specific journey."""
        return f"{self.start.crs}_{self.dest.crs}_{self.date}_{self.time}"

    def get_stop_details(self, station: Station):
        for stop in self.service_details:
            if stop.get("tiploc") == station.tiploc:
                return stop
        else:
            return None

    def _resolve_uid_rid(self):
        """Finds the UID and RID from Darwin's schedules, else the UID from
        the local timetable file."""
        match = self._darwin_match()
        if match:
            return UID(match[0]), RID(match[1])
        uids = self._candidate_uids()
        uid, rid = None, None
        for uid in uids:
            # RID lookup confirms which timetable candidate runs on this date.
            rid = self._resolve_rid(uid)
            if rid:
                break
        return (UID(uid) if uid else None), rid

    def _darwin_match(self):
        self._refresh_station_mappings()
        try:
            return DARWIN_SCHEDULES.find(
                self.start.tiploc, self.time, self.dest.tiploc, self.ssd
            )
        except Exception as e:
            logging.getLogger(self.__class__.__name__).error(
                f"Darwin schedule lookup failed: {e}"
            )
            return None

    def _candidate_uids(self):
        self._refresh_station_mappings()
        full_uids = CIF_TIMETABLE.find_service_uid(
            self.start, self.time, self.dest, self._date
        )
        update_uids = CIF_TIMETABLE.find_service_uid(
            self.start, self.time, self.dest, self._date, update=True
        )
        return list(dict.fromkeys(full_uids + update_uids))

    def _refresh_station_mappings(self):
        for station in (self.start, self.dest):
            if not station.tiploc and station.crs:
                station.tiploc = CIF_TIMETABLE.get_station(target_crs=station.crs)

    def _resolve_rid(self, uid):
        if not uid:
            return None
        found_rid = find_service_rid(uid, self.sdd)
        return RID(found_rid) if found_rid else None

    @property
    def date(self):
        return self._date.strftime("%d/%m/%Y")

    @property
    def ssd(self):
        return self._date.strftime("%Y-%m-%d")

    @property
    def sdd(self):
        return self._date.strftime("%Y%m%d")

    def check_for_update(self):
        match = self._darwin_match()
        if match:
            self._set_resolved_service(match[0], RID(match[1]))
            return
        uids = [self.uid] if self.uid else []
        if self.uid:
            rid = self._resolve_rid(self.uid)
            if rid:
                self._set_resolved_service(self.uid, rid)
                return
        uids = [uid for uid in self._candidate_uids() if uid not in uids]
        for uid in uids:
            rid = self._resolve_rid(uid)
            if rid:
                self._set_resolved_service(uid, rid)
                break

    def _set_resolved_service(self, uid, rid):
        self.uid = UID(uid)
        self.rid = rid
        self.service_details = find_service_details(rid) or []
        stop = self.get_stop_details(self.start)
        if stop and stop.get("platform"):
            self.platform = Platform(stop.get("platform"))
        logging.getLogger(self.__class__.__name__).info(
            f"Resolved service {self.get_id()}: UID {self.uid}, RID {self.rid}"
        )

    def get_rtt_link(self, detailed=False):
        link = f"https://www.realtimetrains.co.uk/service/gb-nr:{self.uid}/{self.ssd}"
        if detailed:
            link += "/detailed"
        return link

    def get_nr_link(self):
        return f"https://www.nationalrail.co.uk/live-trains/details/?sid={self.rid}&type=departures&targetCrs={self.start.crs}"


class ServiceGroup:
    def __init__(
        self,
        services: List[Service],
    ):
        self._logger = logging.getLogger(self.__class__.__name__)
        self._services = services
        self._services_by_rid = {}
        self.lock = RLock()
        with self.lock:
            for service in self._services:
                if service.rid not in self._services_by_rid:
                    self._services_by_rid[service.rid] = [service]
                else:
                    self._services_by_rid[service.rid].append(service)

    def __iter__(self):
        return iter(self._services)

    def __len__(self):
        return len(self._services)

    def get_services_by_rid(self, rid: RID) -> List:
        return self._services_by_rid.get(rid, [])

    def add_service(self, service: Service):
        with self.lock:
            self._services.append(service)
            if service.rid not in self._services_by_rid:
                self._services_by_rid[service.rid] = [service]
            else:
                self._services_by_rid[service.rid].append(service)
            self._logger.info(
                f"Now tracking service {service.rid}: {service.time} from {service.start.crs} to {service.dest.crs}"
            )

    def reindex_service(self, service: Service, old_rid: Optional[RID]):
        """Call after a tracked service's ``rid`` changes, so Darwin
        updates (looked up by RID) reach it."""
        with self.lock:
            bucket = self._services_by_rid.get(old_rid, [])
            if service in bucket:
                bucket.remove(service)
            self._services_by_rid.setdefault(service.rid, []).append(service)

    def remove_service(self, service: Service):
        with self.lock:
            idx_to_delete = None
            for idx, existing_service in enumerate(
                self._services_by_rid.get(service.rid, [])
            ):
                if service == existing_service:
                    idx_to_delete = idx
            if idx_to_delete is not None:
                del self._services_by_rid[service.rid][idx_to_delete]
            idx_to_delete = None
            for idx, existing_service in enumerate(self._services):
                if service == existing_service:
                    idx_to_delete = idx
            if idx_to_delete is not None:
                del self._services[idx_to_delete]
                self._logger.info(
                    f"Stopped tracking service {service.rid}: {service.time} from {service.start.crs} to {service.dest.crs}"
                )

    def get_next_service(self):
        now = datetime.now()
        future_events = []

        for obj in self._services:
            # Combine attributes and parse into a datetime object
            dt_str = f"{obj.date} {obj.time}"
            dt_obj = datetime.strptime(dt_str, "%d/%m/%Y %H:%M")

            # Filter: Only keep if the event is now or in the future
            if dt_obj >= now:
                # Store the key, the object itself, and the parsed datetime for sorting
                future_events.append((obj, dt_obj))

        # Sort by the datetime object (the 3rd element in our tuple)
        future_events.sort(key=lambda x: x[1])

        # Return the first one (the nearest)
        return future_events[0][0] if future_events else None
