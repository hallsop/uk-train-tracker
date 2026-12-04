from dataclasses import dataclass, field
from typing import Dict, List, Optional
from threading import RLock
from uk_train_tracker.allocation_consist_types import ScheduleFormation
from uk_train_tracker.darwin_types import UID


@dataclass
class Unit:
    """Represents a physical train unit (e.g., '350105')."""

    unit_id: str
    class_type: Optional[str] = None
    # We map RID to the specific formation for that service
    allocations: Dict[UID, ScheduleFormation] = field(default_factory=dict)

    @property
    def current_uid(self) -> Optional[UID]:
        """Returns the most recent UID if any allocations exist."""
        if not self.allocations:
            return None
        # Returns the last added UID
        return list(self.allocations.keys())[-1]

    def add_allocation(self, formation: ScheduleFormation):
        """Adds or updates an allocation for a specific RID."""
        self.allocations.pop(formation.uid, None)
        self.allocations[formation.uid] = formation

    def get_formation(self, uid: UID) -> Optional[ScheduleFormation]:
        """Retrieves the consist/formation info for a specific journey."""
        return self.allocations.get(uid)

    def __repr__(self):
        return f"<Unit {self.unit_id} (Allocations: {len(self.allocations)})>"


class UnitGroup:
    """A thread-safe container for managing a fleet of Units."""

    def __init__(self, units: Optional[List[Unit]] = None):
        # Index by unit_id for O(1) lookups
        self._units: Dict[str, Unit] = {u.unit_id: u for u in units} if units else {}
        # The lock ensures thread safety between Google Sheet sync and Kafka updates
        self.lock = RLock()

    def get_unit_by_id(self, unit_id: str) -> Optional[Unit]:
        """Fetches a unit from the tracked group."""
        with self.lock:
            return self._units.get(unit_id)

    def add_unit(self, unit: Unit):
        """Adds a new unit to be tracked (called by Google Sheet pull)."""
        with self.lock:
            if unit.unit_id not in self._units:
                self._units[unit.unit_id] = unit

    def remove_unit_by_id(self, unit_id: str):
        """Removes a unit from tracking (called by Google Sheet pull)."""
        with self.lock:
            if unit_id in self._units:
                del self._units[unit_id]

    def get_all_units(self) -> List[Unit]:
        with self.lock:
            return list(self._units.values())

    def get_units_for_uid(self, uid: UID) -> List[Unit]:
        """Finds all units currently assigned to a specific service."""
        with self.lock:
            return [u for u in self._units.values() if uid in u.allocations]

    def __iter__(self):
        """Allows for: for unit in unit_group: ..."""
        with self.lock:
            # We return a list copy to prevent issues if the dict changes during iteration
            return iter(list(self._units.values()))

    def __len__(self):
        with self.lock:
            return len(self._units)
