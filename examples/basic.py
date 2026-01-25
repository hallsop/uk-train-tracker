import argparse
import time
from datetime import datetime, timedelta
from typing import Optional
from uk_train_tracker.service_info import Service, ServiceGroup, Station
from uk_train_tracker.darwin_tracker import DarwinTracker
from dotenv import load_dotenv

load_dotenv()


class TrackedService(Service):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.last_delay_notif_mins: Optional[int] = None
        self.delay_notif_mins_pending: Optional[int] = None
        self.notified_15: bool = False
        self.notified_5: bool = False
        self.notified_next: bool = False


def time_change_callback(service: TrackedService):
    est_dt = datetime.strptime(
        f"{service.date} {service.estimated_dep}", "%d/%m/%Y %H:%M"
    )
    orig_dt = datetime.strptime(f"{service.date} {service.time}", "%d/%m/%Y %H:%M")
    delay_mins = int((est_dt - orig_dt).total_seconds() / 60)
    if delay_mins > 0 and service.last_delay_notif_mins is None:
        service.last_delay_notif_mins = 0

    if service.last_delay_notif_mins is not None:
        if (
            service.last_delay_notif_mins > delay_mins
            or service.last_delay_notif_mins + 2 < delay_mins
        ):
            service.delay_notif_mins_pending = delay_mins


def parse_service(args):
    if len(args) % 4 != 0:
        raise ValueError(
            "Arguments must be in multiples of 4: <date> <time> <start> <dest>"
        )
    services = []
    for i in range(0, len(args), 4):
        date_str, time_str, start_crs, dest_crs = args[i : i + 4]
        services.append(
            TrackedService(
                start=Station.from_crs(start_crs),
                dest=Station.from_crs(dest_crs),
                date=datetime.strptime(date_str, "%Y%m%d"),
                time=time_str,
            )
        )
    return ServiceGroup(services)


def main():
    parser = argparse.ArgumentParser(
        description="Track train services by date, time, start, and destination CRS."
    )
    parser.add_argument(
        "service",
        nargs="+",
        help="Tuples of <date> <time> <start> <dest> (e.g. 20260125 12:34 KGX EDB)",
    )
    args = parser.parse_args()

    try:
        services = parse_service(args.service)
    except ValueError as e:
        print(e)
        parser.print_help()
        return

    tracker = DarwinTracker(services, time_change_callback=time_change_callback)

    print("Tracking services:")
    for s in services:
        print(f"  {s.date} {s.time} from {s.start.crs} to {s.dest.crs}")
    print("Press Ctrl+C to exit.")
    last_messages_tick = time.time()
    try:
        while True:
            if time.time() - last_messages_tick >= 1:
                with services.lock:
                    now = datetime.now()
                    for service in services:
                        if service.cancelled:
                            reason = service.cancel_reason.reason_string
                            msg_out = (
                                f"The {service.time} from {service.start.name} "
                                f"to {service.dest.name} has been cancelled\n\n"
                                f"{reason}\n\n"
                                f"Details: {service.get_nr_link()}"
                            )
                            print(msg_out)
                            del service
                            break

                        if service.delay_notif_mins_pending:
                            service.last_delay_notif_mins = (
                                service.delay_notif_mins_pending
                            )
                            msg_out = f"The {service.time} service from {service.start.name} to {service.dest.name} is now estimated at *{service.estimated_dep}*"
                            if service.delay_notif_mins_pending > 0:
                                msg_out += (
                                    f" ({service.delay_notif_mins_pending}m delay)"
                                )

                            late_code = service.late_reason
                            if late_code:
                                msg_out += f"\n\nReason: {service.late_reason.reason_string(late_code)}"
                            service.delay_notif_mins_pending = None
                            print(msg_out)

                        dep_str = (
                            service.estimated_dep
                            if service.estimated_dep
                            else service.time
                        )
                        est_dep_time = datetime.strptime(
                            f"{service.date} {dep_str}", "%d/%m/%Y %H:%M"
                        )
                        orig_dep_time = datetime.strptime(
                            f"{service.date} {service.time}", "%d/%m/%Y %H:%M"
                        )

                        delay_mins = int(
                            (est_dep_time - orig_dep_time).total_seconds() / 60
                        )
                        remaining_minutes = round(
                            (est_dep_time - now).total_seconds() / 60
                        )

                        num = None
                        # Check windows for notifications
                        if (
                            est_dep_time - timedelta(minutes=15, seconds=30)
                            <= now
                            <= est_dep_time
                            and not service.notified_15
                        ):
                            num = remaining_minutes
                            service.notified_15 = True
                        elif (
                            est_dep_time - timedelta(minutes=5, seconds=30)
                            <= now
                            <= est_dep_time
                            and not service.notified_5
                        ):
                            num = remaining_minutes
                            service.notified_5 = True

                        if num is not None:
                            status = (
                                "will depart"
                                if service.estimated_dep
                                else "is scheduled to depart"
                            )
                            msg_out = f"The {service.time} from {service.start.name} to {service.dest.name} {status} in *{num}* minutes"
                            if service.platform:
                                msg_out += f" from platform {service.platform}"
                            if delay_mins > 0:
                                msg_out += (
                                    f" ({delay_mins}m delay - {service.estimated_dep})"
                                )
                            msg_out += "."
                            if service.rid and not service.notified_5:
                                msg_out += (
                                    f"\n\nTrack this train: {service.get_rtt_link()}"
                                )
                            print(msg_out)
                last_messages_tick = time.time()

    except KeyboardInterrupt:
        print("Shutting down tracker...")
        tracker.teardown()


if __name__ == "__main__":
    main()
