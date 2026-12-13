from enum import Enum
from typing import List, Dict, Annotated, Optional
from dataclasses import dataclass, field
from datetime import datetime

from uk_train_tracker.darwin_types import UID, Station, DarwinTime
from uk_train_tracker.service_info import Service

# Constants & Type Aliases
CoachNumber = Annotated[str, "Coach Letter/Number (e.g., 'A', 'H')"]
CoachClass = Annotated[str, "Coach Class (First, Standard, Composite)"]
VehicleId = Annotated[str, "Physical Unit/Vehicle Number"]


class FormationSource(Enum):
    AUTOMATIC = "A"
    MANUAL = "M"
    DARWIN = "D"


class ToiletType(Enum):
    NONE = "None"
    STANDARD = "Standard"
    ACCESSIBLE = "Accessible"
    UNAVAILABLE = "Unavailable"


@dataclass
class Coach:
    coach_number: CoachNumber
    coach_class: CoachClass  # Usually 'F', 'S', or 'C'
    toilet_type: Optional[ToiletType] = None
    is_quiet_zone: bool = False
    has_wheelchair_space: bool = False

    @classmethod
    def from_dict(cls, data: Dict):
        # Maps the Darwin 'coach' element
        return cls(
            coach_number=data.get("coachNo"),
            coach_class=data.get("class"),
            toilet_type=(
                ToiletType(data.get("toilet", "None")) if data.get("toilet") else None
            ),
            is_quiet_zone=data.get("quiet") == "true",
            has_wheelchair_space=data.get("wheelchair") == "true",
        )


@dataclass
class UnitAllocation:
    unit_id: VehicleId
    coaches: List[Coach] = field(default_factory=list)
    # The section of the journey this unit is allocated to (one service can
    # list several allocations, e.g. per section or at a reversal).
    start_tpl: Optional[str] = None
    dest_tpl: Optional[str] = None
    dt: Optional[datetime] = None


@dataclass
class ScheduleFormation:
    uid: UID
    units: List[UnitAllocation] = field(default_factory=list)
    start_tpl: Optional[str] = None
    dest_tpl: Optional[str] = None
    dt: Optional[datetime] = None
    service: Optional[Service] = None

    def get_service(self):
        if not (self.start_tpl and self.dest_tpl and self.dt):
            return None
        self.service = Service(
            start=Station.from_tpl(self.start_tpl),
            dest=Station.from_tpl(self.dest_tpl),
            date=self.dt,
            time=DarwinTime(self.dt.strftime("%H:%M")),
            uid=self.uid,
        )
