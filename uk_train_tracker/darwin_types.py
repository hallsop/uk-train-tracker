from abc import ABC
from enum import Enum
from datetime import datetime
from typing import Union, List, Dict, Annotated, Optional
from dataclasses import dataclass, field, InitVar
from collections import UserString

from uk_train_tracker.cif_timetable import CIF_TIMETABLE
from uk_train_tracker.ldbsvws import (
    get_station_info,
    get_cancel_reason,
    get_late_reason,
)

# Unfortunately the schema for these isn't documented well so its a bit trial and error with parsing
# https://wiki.openraildata.com/index.php/Darwin:Schedule_Element is a good resource


def ensure_list(val) -> List:
    """Converts single dict/str to list, or returns empty list if None."""
    if val is None:
        return []
    if isinstance(val, (list, tuple)):
        return list(val)
    return [val]


@dataclass
class ScheduledDepartureDate:
    string: str

    @property
    def datetime(self):
        date_obj = datetime.strptime(self.string, "%Y-%m-%d")
        return date_obj


class DarwinTime(UserString):
    def __init__(self, seq):
        # Ensure we're storing the string version of whatever is passed in
        super().__init__(str(seq))

    def __repr__(self):
        return self.data


RID = Annotated[str, "Unique RTTI ID "]
UID = Annotated[str, "TSDB Train UID value"]
TrainId = Annotated[str, "Train ID value (headcode)"]
TrainOperatingCompany = Annotated[
    str, "Train Operating Company Code"
]  # May want to lookup on this in future
TrainCategory = Annotated[str, "Train Category"]
RSID = Annotated[str, "Retail Service ID"]
FID = Annotated[str, "Formation ID"]

WTD = Annotated[DarwinTime, "Working Time of Departure"]
WTP = Annotated[DarwinTime, "Working Time of Passing"]
WTA = Annotated[DarwinTime, "Working Time of Arrival"]
PTD = Annotated[DarwinTime, "Planned Time of Departure"]
PTP = Annotated[DarwinTime, "Planned Time of Passing"]
PTA = Annotated[DarwinTime, "Planned Time of Arrival"]


class TrainActivity(Enum):
    # --- Vehicle & Locomotive Operations ---
    DETACH_VEHICLES = "-D"  # Stops to detach vehicles
    ATTACH_DETACH_VEHICLES = "-T"  # Stops to attach and detach vehicles
    ATTACH_VEHICLES = "-U"  # Stops to attach vehicles
    ATTACH_DETACH_ASSIST = "AE"  # Attach/Detach assisting locomotive
    BANKING_LOCO = "BL"  # Stops for banking locomotive
    LOCO_ON_REAR = "OR"  # Train Locomotive on rear
    PROPELLING = "PR"  # Propelling between points shown
    RUN_ROUND = "RR"  # Stops for locomotive to run round train
    CHANGE_LOCO = "L"  # Stops for changing locomotive
    WATERING = "W"  # Stops for watering of coaches

    # --- Passenger & Public Stops ---
    SET_DOWN = "D"  # Stops to set down passengers (shows 's')
    PICK_UP = "U"  # Stops to take up passengers (shows 'u')
    TAKE_SET_DOWN = "T"  # Stops to Take Up and Set Down passengers
    REQUEST_STOP = "R"  # Stops when required (shows 'x')
    NOT_ADVERTISED = "N"  # Stop not advertised

    # --- Operational & Crew ---
    CHANGE_CREW = "C"  # Stops to change traincrew
    EXAMINATION = "E"  # Stops for examination
    STAFF_STOP = "S"  # Stops for Railway Personnel Only
    OPERATING_REASONS = "OP"  # Stops for other operating reasons
    REVERSING_MOVE = "RM"  # Stops for reversing move or driver changes ends
    TABLET_STAFF_TOKEN = "TW"  # Stops or passes for tablet, staff or token

    # --- Planning & Timing ---
    SHUNT_FOR_PASS = "A"  # Stops or shunts for other trains to pass
    X_ON_ARRIVAL = "AX"  # Shows as 'X' on arrival
    DATA_TO_ADD = "G"  # GBPRTT Data to add
    NOTIONAL_MERGE_H = "H"  # Notional activity to prevent WTT columns merge
    NOTIONAL_MERGE_HH = "HH"  # As H, to prevent WTT column merge (3rd Col)
    PASS_ON_SINGLE_LINE = "X"  # Passes another train at crossing point
    TRAIN_BEGINS = "TB"  # Train Begins (Origin)
    TRAIN_FINISHES = "TF"  # Train Finishes (Destination)
    TOPS_REPORTING = "TS"  # Activity requested for TOPS reporting purposes

    # --- Revenue & Examination ---
    PASSENGER_COUNT = "K"  # Passenger count point
    TICKET_COLLECT_EXAM = "KC"  # Ticket collection and examination point
    TICKET_EXAM = "KE"  # Ticket examination point
    TICKET_EXAM_FIRST = "KF"  # Ticket examination point - first class only
    SELECTIVE_TICKET_EXAM = "KS"  # Selective Ticket Examination Point

    @classmethod
    def from_code(cls, code: str) -> Optional["TrainActivity"]:
        if code != "":
            return cls(code)
        return None

    def __str__(self):
        return f"{self.name} ({self.value})"


@dataclass
class Station:
    tiploc: str
    crs: str
    station_info: Optional[Dict] = None

    @classmethod
    def from_tpl(cls, tpl):
        crs = CIF_TIMETABLE.get_station(target_tpl=tpl)
        return cls(tiploc=tpl, crs=crs)

    @classmethod
    def from_crs(cls, crs):
        tpl = CIF_TIMETABLE.get_station(target_crs=crs)
        return cls(tiploc=tpl, crs=crs)

    @property
    def name(self):
        # Not thread safe, due to call to get_station_info
        if not self.station_info:
            self.get_station_info()
        return self.station_info.get("name")

    def get_station_info(self):
        self.station_info = get_station_info(crs=self.crs)

    def __eq__(self, value):
        return value.tiploc == self.tiploc


@dataclass
class CancelReason:
    reason_code: str
    _reason_string: Optional[str] = None

    @property
    def reason_string(self):
        if self._reason_string is None:
            self._reason_string = self._get_canc_reason()
        return self._reason_string

    def _get_canc_reason(self):
        try:
            return get_cancel_reason(self.reason_code)
        except Exception:
            return None


@dataclass
class DivertedReason(CancelReason):
    pass


@dataclass(kw_only=True)
class ScheduleLocationType(ABC):
    tpl: InitVar[str]
    station: Station = field(init=False)
    act: List[TrainActivity] = field(default_factory=list)
    planAct: List[TrainActivity] = field(default_factory=list)
    can: bool = False
    fid: Optional[FID] = None
    wta: Optional[WTA] = None
    wtp: Optional[WTP] = None
    wtd: Optional[WTD] = None
    cancelReason: Optional[CancelReason] = None
    affectedByDiversion: bool = False

    @staticmethod
    def _parse_act(act_strs: str):
        acts = []
        for i in range(0, len(act_strs), 2):
            code = act_strs[i : i + 2]
            if code:
                acts.append(TrainActivity.from_code(code.strip()))
        return acts

    def __post_init__(self, tpl):
        self.station = Station.from_tpl(tpl)
        if isinstance(self.act, str):
            self.act = self._parse_act(self.act)
        if isinstance(self.planAct, str):
            self.planAct = self._parse_act(self.planAct)
        if isinstance(self.wtd, str):
            self.wtd = WTD(self.wtd)
        if isinstance(self.wtp, str):
            self.wtp = WTP(self.wtp)
        if isinstance(self.wta, str):
            self.wta = WTA(self.wta)
        if isinstance(self.fid, str):
            self.fid = FID(self.fid)
        if isinstance(self.can, str):
            self.can = self.can.lower() == "true"
        if isinstance(self.cancelReason, str):
            self.cancelReason = CancelReason(self.cancelReason)
        if isinstance(self.affectedByDiversion, str):
            self.affectedByDiversion = self.affectedByDiversion == "true"


@dataclass(kw_only=True)
class PassengerLocationType(ScheduleLocationType):
    avgLoading: Optional[str] = None
    ptd: Optional[PTD] = None
    pta: Optional[PTA] = None

    def __post_init__(self, *args):
        super().__post_init__(*args)
        if isinstance(self.ptd, str):
            self.ptd = PTD(self.ptd)
        if isinstance(self.pta, str):
            self.pta = PTA(self.pta)


@dataclass(kw_only=True)
class Origin(PassengerLocationType):
    ptd: PTD
    wtd: WTD
    fd: Optional[str] = None


@dataclass(kw_only=True)
class OperationalOrigin(ScheduleLocationType):
    wtd: WTD


@dataclass(kw_only=True)
class PassingPoint(ScheduleLocationType):
    wtp: WTP
    rdelay: Optional[str] = None


@dataclass(kw_only=True)
class IntermediatePoint(PassengerLocationType):
    pta: PTA
    ptd: PTD
    wta: WTA
    wtd: WTD
    fd: Optional[str] = None
    rdelay: Optional[str] = None


@dataclass(kw_only=True)
class OperationalStop(ScheduleLocationType):
    wta: WTA
    wtd: WTD
    rdelay: Optional[str] = None


@dataclass(kw_only=True)
class Destination(PassengerLocationType):
    pta: PTA
    wta: WTA
    fid: Optional[str] = None
    rdelay: Optional[str] = None


@dataclass(kw_only=True)
class OperationalDestination(ScheduleLocationType):
    wta: WTA
    rdelay: Optional[str] = None


@dataclass
class LateReason:
    reason_code: str
    _reason_string: Optional[str] = None

    @property
    def reason_string(self):
        if self._reason_string is None:
            self._reason_string = self._get_late_reason()
        return self._reason_string

    def _get_late_reason(self):
        try:
            return get_late_reason(self.reason_code)
        except Exception:
            return None


@dataclass
class Schedule:
    rid: RID
    uid: UID
    train_id: TrainId
    ssd: ScheduledDepartureDate
    toc: TrainOperatingCompany
    train_category: TrainCategory
    is_passenger_service: bool
    deleted: bool

    rsid: Optional[RSID] = None
    origin: List[Origin] = field(default_factory=list)
    operational_origin: List[OperationalOrigin] = field(default_factory=list)
    passing_points: List[PassingPoint] = field(default_factory=list)
    intermediate_points: List[IntermediatePoint] = field(default_factory=list)
    operational_stops: List[OperationalStop] = field(default_factory=list)
    destination: List[Destination] = field(default_factory=list)
    operational_destination: List[OperationalDestination] = field(default_factory=list)
    cancel_reason: Optional[CancelReason] = None
    diverted_via: Optional[Station] = None
    diverted_reason: Optional[DivertedReason] = None

    @classmethod
    def from_dict(cls, data: Dict) -> "Schedule":
        return cls(
            rid=RID(data.get("rid")),
            uid=UID(data.get("uid")) if data.get("uid") else None,
            train_id=TrainId(data.get("trainId")) if data.get("trainId") else None,
            ssd=ScheduledDepartureDate(data.get("ssd")) if data.get("ssd") else None,
            toc=TrainOperatingCompany(data.get("toc")) if data.get("toc") else None,
            train_category=(
                TrainCategory(data.get("trainCat")) if data.get("trainCat") else None
            ),
            rsid=RSID(data.get("rsid")) if data.get("rsid") else None,
            is_passenger_service=data.get("isPassengerSvc") != "false",
            origin=(
                [Origin(**o) for o in ensure_list(data.get("OR"))]
                if data.get("OR")
                else []
            ),
            operational_origin=(
                [OperationalOrigin(**o) for o in ensure_list(data.get("OPOR"))]
                if data.get("OPOR")
                else []
            ),
            destination=(
                [Destination(**dt) for dt in ensure_list(data.get("DT"))]
                if data.get("DT")
                else []
            ),
            operational_destination=(
                [OperationalDestination(**dt) for dt in ensure_list(data.get("OPDT"))]
                if data.get("OPDT")
                else []
            ),
            passing_points=(
                [PassingPoint(**p) for p in ensure_list(data.get("PP"))]
                if data.get("PP")
                else []
            ),
            intermediate_points=(
                [IntermediatePoint(**i) for i in ensure_list(data.get("IP"))]
                if data.get("IP")
                else []
            ),
            operational_stops=(
                [OperationalStop(**o) for o in ensure_list(data.get("OPIP"))]
                if data.get("OPIP")
                else []
            ),
            cancel_reason=(
                CancelReason(data.get("cancelReason"))
                if data.get("cancelReason")
                else None
            ),
            deleted=data.get("deleted") != "false",
            diverted_via=(
                Station.from_tpl(data.get("DivertedVia"))
                if data.get("DivertedVia")
                else None
            ),
            diverted_reason=(
                DivertedReason(data.get("DivertedReason"))
                if data.get("DivertedReason")
                else None
            ),
        )


class Schedules:
    def __init__(self, raw_data: Union[List, Dict]):
        raw_data = ensure_list(raw_data)

        self.list: List[Schedule] = [Schedule.from_dict(item) for item in raw_data]

    def __iter__(self):
        return iter(self.list)

    def __len__(self):
        return len(self.list)


@dataclass
class Platform:
    number: Optional[str]
    platsup: bool = False
    cisPlatsup: bool = False
    platsrc: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict):
        num = data.get("", None)

        return cls(
            number=num,
            platsup=data.get("platsup", False),
            cisPlatsup=data.get("cisPlatsup", False),
            platsrc=data.get("platsrc", None),
        )

    def __post_init__(self):
        if isinstance(self.platsup, str):
            self.platsup = self.platsup.lower() == "true"

        if isinstance(self.cisPlatsup, str):
            self.cisPlatsup = self.cisPlatsup.lower() == "true"

    def should_display(self):
        return not self.platsup


@dataclass(kw_only=True)
class TrainStatusTiming:
    et: Optional[DarwinTime] = None
    at: Optional[DarwinTime] = None
    wet: Optional[DarwinTime] = None
    etmin: Optional[DarwinTime] = None
    etUnknown: Optional[DarwinTime] = None
    delayed: bool = False
    src: Optional[str] = None
    atClass: Optional[str] = None
    srcInst: Optional[str] = None
    atRemoved: bool = False

    def __post_init__(self):
        if isinstance(self.delayed, str):
            self.delayed = self.delayed.lower() == "true"
        self.et = DarwinTime(self.et) if self.et is not None else None
        self.at = DarwinTime(self.at) if self.at is not None else None
        self.wet = DarwinTime(self.wet) if self.wet is not None else None
        self.etmin = DarwinTime(self.etmin) if self.etmin is not None else None
        if isinstance(self.atRemoved, str):
            self.atRemoved = self.atRemoved.lower() == "true"


@dataclass(kw_only=True)
class TrainStatusLocationType:
    station: Station
    pta: Optional[PTA] = None
    ptd: Optional[PTD] = None
    ptp: Optional[PTP] = None
    wta: Optional[WTA] = None
    wtd: Optional[WTD] = None
    wtp: Optional[WTP] = None
    plat: Optional[Platform] = None
    arr: Optional[TrainStatusTiming] = None
    dep: Optional[TrainStatusTiming] = None
    pass_: Optional[TrainStatusTiming] = None
    length: Optional[str] = None
    late_reason: Optional[LateReason] = None
    suppr: bool = False
    detachFront: bool = False
    uncertainty: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict):
        if "pass" in data:  # pass is a reserved keyword
            data["pass_"] = data.pop("pass")
        data["station"] = Station.from_tpl(data.pop("tpl"))
        if "LateReason" in data:
            data["late_reason"] = LateReason(data.pop("LateReason"))
        return cls(**data)

    def __post_init__(self):
        self.arr = TrainStatusTiming(**self.arr) if self.arr is not None else None
        self.dep = TrainStatusTiming(**self.dep) if self.dep is not None else None
        self.pass_ = (
            TrainStatusTiming(**self.pass_) if self.pass_ is not None else self.pass_
        )
        if self.plat is not None:
            if isinstance(self.plat, dict):
                self.plat = Platform.from_dict(self.plat)
            elif isinstance(self.plat, str):
                self.plat = Platform(self.plat)
            else:
                raise NotImplementedError

        if isinstance(self.pta, str):
            self.pta = PTA(self.pta)
        if isinstance(self.ptp, str):
            self.ptp = PTP(self.ptp)
        if isinstance(self.ptd, str):
            self.ptd = PTD(self.ptd)
        if isinstance(self.wta, str):
            self.wta = WTA(self.wta)
        if isinstance(self.wtp, str):
            self.wtp = WTP(self.wtp)
        if isinstance(self.wtd, str):
            self.wtd = WTD(self.wtd)
        if isinstance(self.suppr, str):
            self.suppr = self.suppr == "true"
        if isinstance(self.detachFront, str):
            self.detachFront = self.detachFront == "true"


@dataclass
class TrainStatus:
    rid: RID
    uid: UID
    ssd: ScheduledDepartureDate
    location: List[TrainStatusLocationType]

    @classmethod
    def from_dict(cls, data: dict):
        return cls(
            rid=data.get("rid"),
            uid=data.get("uid"),
            ssd=ScheduledDepartureDate(data.get("ssd")),
            location=[
                TrainStatusLocationType.from_dict(loc)
                for loc in ensure_list(data.get("Location"))
            ],
        )
