import argparse
import time
import logging
from typing import Optional
from dotenv import load_dotenv

from uk_train_tracker.unit_info import UnitGroup, Unit
from uk_train_tracker.allocation_consist_tracker import AllocationConsistTracker

load_dotenv()

# Setup basic logging to see Kafka activity
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)


def unit_detected_callback(unit: Unit):
    """
    Triggered whenever the tracker processes a message involving this unit.
    Only prints if the unit is in the target list.
    """
    current_rid = unit.current_rid
    formation = unit.get_formation(current_rid)
    if not formation:
        return

    print(f"\n[UNIT UPDATE] Unit {unit.unit_id} detected!")
    print(f"  Service RID: {current_rid}")
    print(f"  Source:      {formation.src.name if formation.src else 'Unknown'}")
    consist = [u.unit_id for u in formation.units]
    if len(consist) > 1:
        print(
            f"  Consist:     Working in multiple with {', '.join([uid for uid in consist if uid != unit.unit_id])}"
        )
    else:
        print(f"  Consist:     Working as a single unit.")
    print(f"  Total Allocations today: {len(unit.allocations)}")
    print("-" * 40)


def main():
    parser = argparse.ArgumentParser(
        description="Track specific physical train units via Darwin Allocations."
    )
    parser.add_argument(
        "unit_ids", nargs="+", help="The unit numbers to track (e.g., 350105 390123)"
    )
    args = parser.parse_args()

    target_unit_ids = set(args.unit_ids)

    # Initialize the fleet manager with only the target units
    units = UnitGroup([Unit(id) for id in target_unit_ids])

    # Initialize the tracker with a callback that knows the target units
    tracker = AllocationConsistTracker(
        units=units, unit_detected_callback=unit_detected_callback
    )

    print(f"Monitoring Kafka for Units: {', '.join(target_unit_ids)}")
    print("Historical allocations for this session will be stored in memory.")
    print("Press Ctrl+C to exit.")

    try:
        while True:
            time.sleep(10)
            for unit_id in target_unit_ids:
                unit = units.get_unit_by_id(unit_id)
                if unit and unit.allocations:
                    print(
                        f"... Unit {unit_id} has been seen on {len(unit.allocations)} services so far."
                    )
                else:
                    print(f"... Waiting for first sighting of {unit_id}...")

    except KeyboardInterrupt:
        print("\nStopping Allocation Tracker...")
        tracker.teardown()


if __name__ == "__main__":
    main()
