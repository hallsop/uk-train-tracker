import os
import certifi
import json
import time
import threading
import queue
import warnings
import requests
import traceback
from datetime import datetime, timedelta
from dotenv import load_dotenv
from confluent_kafka import Consumer
from whatsapp_api_client_python import API as WhatsAppAPI
from examples.utils.google_sheets import get_sheet_connection, pull, push
from uk_train_tracker.constants import DARWIN_KAFKA
from uk_train_tracker.darwin_types import Schedules, TrainStatus
from uk_train_tracker.darwin_tracker import DarwinTracker
from uk_train_tracker.service_info import ServiceGroup
from typing import Dict
from google import genai
from google.genai import types
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)
from google.api_core import exceptions
import random

warnings.filterwarnings("ignore")
load_dotenv()

# --- Global Shared State ---
services = {}
services_lock = threading.Lock()
message_queue = queue.Queue()
wks = None

# --- Background Workers ---
global chat, current_seed
current_seed = None
chat = None


@retry(
    # Wait 2^x * 2 seconds between retries, maxing at 60 seconds
    wait=wait_exponential(multiplier=2, min=2, max=60),
    # Stop trying after 6 attempts
    stop=stop_after_attempt(6),
    # Only retry if it's a 429 (ResourceExhausted)
    retry=retry_if_exception_type(exceptions.ResourceExhausted),
)
def alter_text_pub_train_style(client, user_text, seed):

    themes = [
        "Victorian Steam",
        "High-Speed Rail",
        "The Grumpy Station Master",
        "The Buffet Car",
        "The Over-Excited Trainspotter",
        "Commuter Chaos",
        "Heritage Steam Lines",
        "Freight Yards",
    ]
    # sys_instr = (
    #     "You are a text transformer. Append the user's input to be themed around "
    #     f"{themes[seed]}. Use train puns (stations, tracks, signals)."
    #     "and pub culture terminology (pints, ales, cheers), as we are on a pub crawl in the UK. Include plenty of emojis. "
    #     "IMPORTANT: Return ONLY the transformed text. No 'Here is your text' or intro. Do not start the message with 'right"
    #     "Do not alter any URLs. The message will be sent in whatsapp so formatting is important. NO MARKDOWN! JUST A RAW URL PLEASE!"
    #     "Keep it brief, it should be fun, but short, only a couple of lines."
    #     "Do not prepend the message with anything like 'right listen up' or 'right' or anything like that. The existing message should form the first part and only be lightly modified if you wish."
    #     "Do not make up reasons for the train being delayed. These will be provided to you if known"
    #     "If the train is delayed, do not encourage getting another pint or taking your time, unless it is over a 15 minute delay."
    #     "Encouragement of more pints is only permitted if the train will depart in more than 20 minutes"
    #     "DO NOT say 'making tracks' - I hate this phrase. "
    #     "Only start, destination and time information can be placed in bold. do not place anything else in bold. Only a single * around each phrase is needed for boldness, e.g. *Bristol Temple Meads*"
    # )

    sys_instr = (
        f"BASE YOUR MESSAGE AROUND THIS THEME: Trains: '{themes[seed]}'. "
        "Your goal is to rewrite a train update for a group on a UK pub crawl. "
        "1. VOICE: Adopt the specific vocabulary, tone, and slang of your theme. "
        "2. CONTENT: Blend this theme with British pub culture (pints, ales, cheers). "
        "3. Use plenty of emojis, keeping to themes above"
        "4. RULES: "
        "   - The existing message should form the first part of the output and only be lightly modified if you wish. Never prepend with an intro."
        "   - Keep it short (2-3 lines max). "
        "   - NO Markdown on URLs. Keep them raw. Never add a URL if it isn't in the message"
        "   - Only bold *Time*, *Origin*, and *Destination*. Use single asterisks. "
        "   - NEVER say 'making tracks'. "
        "   - Do not start with filler words like 'Right', 'Listen up', or 'Here is'. "
        "   - Do not suggest there is a replacement bus when there isn't"
        "   - NEVER remove the number of hours/minutes a delay is, or how long it is until the next train"
        "   - Never invent a reason for a delay."
        "5. CRITICAL TIME LOGIC: "
        "   - If scheduled to depart in, or delayed by < 15 mins: Do NOT suggest more drinks. "
        "   - If scheduled to depart in, or delayed by > 20 mins: You may suggest another pint. "
        "INPUT MESSAGE:"
    )
    global chat, current_seed
    if not chat or current_seed != seed:
        chat = client.chats.create(
            model="gemini-2.0-flash",  # High speed, low latency
            config=types.GenerateContentConfig(
                system_instruction=sys_instr,
                temperature=1.1,  # Higher value = more variety/randomness
                max_output_tokens=500,
            ),
        )
        current_seed = seed

    response = chat.send_message(user_text)

    return response.text


def message_worker(greenAPI, geminiClient):
    """Background thread to handle WhatsApp API calls without blocking the main loop."""
    while True:
        task = message_queue.get()
        if task is None:
            # Poison pill received: Exit loop
            message_queue.task_done()
            break

        msg, debug, seed = task
        target_number = (
            os.environ.get("WHATSAPP_NUMBER") if not debug else "447475472960@c.us"
        )
        if not seed:
            seed = random.randint(0, 7)
        try:
            print(msg)
            if not debug:
                msg_altered = alter_text_pub_train_style(geminiClient, msg, seed)
            else:
                msg_altered = msg
            # Use environment number for debug/admin, or the specific target for alerts
            greenAPI.sending.sendMessage(target_number, str(msg_altered))
        except Exception as e:
            print(f"[Sender Error] {e}")
            greenAPI.sending.sendMessage(
                target_number, f"{e}: {traceback.format_exc()}"
            )
        finally:
            message_queue.task_done()
    print("[Worker] Message queue drained and worker stopped.")


def sync_worker(interval=60):
    """
    Background thread for Google Sheets I/O.
    Refactored to release the lock during slow network calls.
    """
    global services
    while True:
        time.sleep(interval)
        try:
            print("[Sync] Checking for updates in Google Sheets...")

            # 1. Take a snapshot of current services to pass to pull()
            # while the lock is OPEN.
            with services_lock:
                current_list = list(services.values())
            # 2. PERFORM SLOW NETWORK I/O OUTSIDE THE LOCK (10-30s)
            # This allows the main thread to keep processing Kafka messages.
            new_services_list = pull(wks, current_list)

            # 3. Create the new dictionary outside the lock
            new_services_dict = {s.rid: s for s in new_services_list}

            # 4. Re-acquire lock only to update the global reference
            with services_lock:
                # We check for changes to decide if we need to push back
                has_changed = len(new_services_dict) != len(services) or any(
                    rid not in services for rid in new_services_dict
                )

                # Update the main state
                services = new_services_dict
                final_list = list(services.values())

            if has_changed:
                print("[Sync] Change detected. Updating sheet...")
                # 5. Push is also slow, keep it outside the lock
                push(wks, final_list)
            else:
                print("[Sync] No changes found.")

        except Exception as e:
            print(f"[Sync Error] {e}")


def send_message(msg, debug=False, seed=None):
    """Helper to queue messages for the background worker."""
    message_queue.put((msg, debug, seed))


def get_next_service(services: Dict):
    now = datetime.now()
    future_events = []

    for key, obj in services.items():
        # Combine attributes and parse into a datetime object
        dt_str = f"{obj.date} {obj.time}"
        dt_obj = datetime.strptime(dt_str, "%d/%m/%Y %H:%M")

        # Filter: Only keep if the event is now or in the future
        if dt_obj >= now:
            # Store the key, the object itself, and the parsed datetime for sorting
            future_events.append((key, obj, dt_obj))

    # Sort by the datetime object (the 3rd element in our tuple)
    future_events.sort(key=lambda x: x[2])

    # Return the first one (the nearest)
    return future_events[0][1] if future_events else None


# --- Main Kafka Loop ---

config = {
    "bootstrap.servers": DARWIN_KAFKA.BOOTSTRAP_SERVER,
    "group.id": os.environ.get("DARWIN_KAFKA_GROUP_ID"),
    "security.protocol": DARWIN_KAFKA.SECURITY_PROTOCOL,
    "sasl.mechanism": DARWIN_KAFKA.SASL_MECHANISM,
    "sasl.username": os.environ.get("DARWIN_KAFKA_SASL_USERNAME"),
    "sasl.password": os.environ.get("DARWIN_KAFKA_SASL_PASSWORD"),
    "ssl.ca.location": certifi.where(),
    "auto.offset.reset": DARWIN_KAFKA.AUTO_OFFSET_RESET,
}

if __name__ == "__main__":
    tracker = DarwinTracker(ServiceGroup([]))
    # consumer = Consumer(config)
    # consumer.subscribe([DARWIN_KAFKA.TOPIC_NAME])

    # greenAPI = WhatsAppAPI.GreenAPI(os.environ.get('WHATSAPP_INSTANCE_ID'), os.environ.get('WHATSAPP_API_TOKEN'))

    # # Initial Sync (Blocking once at startup is okay)
    # wks = get_sheet_connection(os.environ.get('GOOGLE_SHEET_FILE'), os.environ.get('GOOGLE_SHEET_WORKSHEET'))
    # initial_services = []
    # services = {s.rid: s for s in initial_services}
    # push(wks, list(services.values()))

    # geminiClient = genai.Client(api_key=os.environ.get('GEMINI_API_KEY'))

    # Start Background Threads
    # 1. Sync Worker: Can remain daemon (killable safely)
    # threading.Thread(target=sync_worker, daemon=True).start()

    # 2. Message Worker: NOT daemon, we need to join it later
    # msg_thread = threading.Thread(target=message_worker, args=(greenAPI,geminiClient,))
    # msg_thread.start()

    # last_messages_tick = time.time()

    # try:
    # while True:
    #     msg = consumer.poll(1)

    #     if msg is not None and not msg.error():
    #         envelope = json.loads(msg.value().decode('utf-8'))
    #         payload = json.loads(envelope.get("bytes", "{}"))
    #         uR = payload.get("uR", {})

    #         # 1. Handle Schedule/Cancellation Messages
    #         if "schedule" in uR:
    #             scheds = Schedules(uR["schedule"])

    # for sched in sched:
    #     rid = sched.rid
    #     with services_lock:
    #         target_service = services.get(rid)

    #     if target_service:
    #         if 'deleted' in bs:
    #             send_message(f'Service {rid} deleted from schedule', True)
    #             target_service.check_for_update()

    #         if 'cancelReason' in bs:
    #             # Standardize paths
    #             _or = bs.get('OR', []); _ip = bs.get('IP', []); _dt = bs.get('DT', [])
    #             if isinstance(_or, dict): _or = [_or]
    #             if isinstance(_ip, dict): _ip = [_ip]
    #             if isinstance(_dt, dict): _dt = [_dt]

    # for val in (_or + _ip + _dt):
    #     if val.get('tpl') in [target_service.start.tiploc, target_service.dest.tiploc]:
    #         if val.get('can') == 'true':
    #             reason = get_canc_reason(bs['cancelReason'])
    #             msg_out = (f'The {target_service.time} from {target_service.start.name} '
    #                        f'to {target_service.dest.name} has been cancelled\n\n'
    #                        f'{reason}\n\n'
    #                        f'Details: {target_service.get_nr_link()}')
    #             send_message(msg_out, seed=target_service.seed)

    # 2. Handle Train Alerts

    # if "trainAlert" in uR:
    #     alert = uR["trainAlert"]

    #     alert_services = alert.get("AlertServices", [])
    #     if not isinstance(alert_services, list):
    #         send_message(alert, debug=True)
    #         continue
    #     for s_data in alert_services:
    #         rid = s_data.get("RID")
    #         with services_lock:
    #             target_service = services.get(rid)
    #         if target_service:
    #             notify = False
    #             for crs in s_data.get('Location', []):
    #                 if crs == target_service.start.crs or crs == target_service.dest.crs:
    #                     notify = True
    #                     break
    #             if notify:
    #                 msg_out = f'ALERT: {target_service.time} {target_service.start.name} -> {target_service.dest.name}\n\n{alert.get("AlertText")}'
    #                 send_message(msg_out, seed=target_service.seed)
    #             else:
    #                 send_message(alert, debug=True)

    # 3. Handle TS (Movement) Messages
    # if "TS" in uR:
    #     ts = uR["TS"]
    #     stat = TrainStatus.from_dict(ts)
    #     print(stat)

    #         rid = ts.get("rid")
    #         with services_lock:
    #             target_service = services.get(rid)

    #         if target_service:
    #             locs = ts.get('Location', [])
    #             if isinstance(locs, dict): locs = [locs]

    #             for loc in locs:
    #                 if loc.get("tpl") == target_service.start.tiploc and not target_service.departed:
    #                     # Movement data logic
    #                     at_dep = loc.get('dep', {}).get('at')
    #                     if at_dep:
    #                         target_service.estimated_dep = at_dep
    #                         target_service.departed = True
    #                         continue

    #                     plat = loc.get('plat', None)
    #                     if isinstance(plat, dict): plat = plat.get('', None)

    #                     if plat and target_service.platform != plat:
    #                         msg_out = None
    #                         if target_service.platform is None and target_service.notified_15:
    #                             msg_out = f'The {target_service.time} service from {target_service.start.name} to {target_service.dest.name} will depart from platform {plat}'
    #                         elif target_service.platform is not None and target_service.notified_15:
    #                             msg_out = f'*PLATFORM ALTERATION*\nThe {target_service.time} service from {target_service.start.name} to {target_service.dest.name} will now depart from platform {plat}'
    #                         target_service.platform = plat
    #                         if msg_out: send_message(msg_out, seed=target_service.seed)

    #                     est_dep = loc.get('dep', {}).get('et')
    #                     if est_dep and target_service.estimated_dep != est_dep:
    #                         target_service.estimated_dep = est_dep
    #                         est_dt = datetime.strptime(f'{target_service.date} {est_dep}', "%d/%m/%Y %H:%M")
    #                         orig_dt = datetime.strptime(f'{target_service.date} {target_service.time}', "%d/%m/%Y %H:%M")
    #                         delay_mins = int((est_dt - orig_dt).total_seconds() / 60)

    #                         # Notification Threshold Logic
    #                         notify = False
    #                         if delay_mins > 0 and target_service.last_delay_notif_mins is None:
    #                             target_service.last_delay_notif_mins = 0

    #                         if target_service.last_delay_notif_mins is not None:
    #                             if target_service.last_delay_notif_mins > delay_mins or target_service.last_delay_notif_mins + 2 < delay_mins:
    #                                 notify = True

    #                         if notify:
    #                             target_service.last_delay_notif_mins = delay_mins
    #                             msg_out = f'The {target_service.time} service from {target_service.start.name} to {target_service.dest.name} is now estimated at *{est_dep}*'
    #                             if delay_mins > 0: msg_out += f' ({delay_mins}m delay)'

    #                             late_code = ts.get('LateReason')
    #                             if late_code:
    #                                 msg_out += f'\n\nReason: {get_late_reason(late_code)}'
    #                             send_message(msg_out, seed=target_service.seed)
    #                 elif loc.get("tpl") == target_service.dest.tiploc:
    #                     at_arr = loc.get('arr', {}).get('at')
    #                     if at_arr:
    #                         with services_lock:
    #                             next_service = get_next_service(services)
    #                         if next_service and not next_service.notified_next:
    #                             next_service.notified_next = True
    #                             msg_out = f"Your next train is the {next_service.time} from {next_service.start.name} to {next_service.dest.name}."
    #                             start_str = f"{next_service.date} {next_service.time}"
    #                             start_time = datetime.strptime(start_str, "%d/%m/%Y %H:%M")
    #                             now = datetime.now()
    #                             diff = start_time - now
    #                             total_seconds = diff.total_seconds()
    #                             if total_seconds < 0:
    #                                 send_message(msg_out, seed=next_service.seed)
    #                                 continue
    #                             msg_out += "\n\nYou have "
    #                             total_minutes = int(total_seconds / 60)
    #                             hours = total_minutes // 60
    #                             remaining_mins = total_minutes % 60

    #                             h_label = "hour" if hours == 1 else "hours"
    #                             m_label = "minute" if remaining_mins == 1 else "minutes"
    #                             if hours > 0:
    #                                 msg_out += f"{hours} {h_label} and {remaining_mins} {m_label}"
    #                             else:
    #                                 msg_out += f"{remaining_mins} {m_label}"
    #                             msg_out += " until then."
    #                             send_message(msg_out, seed=next_service.seed)

    # # 4. Timing Notification Logic (Every 1 second)
    # if time.time() - last_messages_tick >= 1:
    #     # Iterate over a snapshot so we don't hold the lock during the loop
    #     with services_lock:
    #         snapshot = list(services.values())

    #     now = datetime.now()
    #     for service in snapshot:
    #         try:
    #             dep_str = service.estimated_dep if service.estimated_dep else service.time
    #             est_dep_time = datetime.strptime(f'{service.date} {dep_str}', "%d/%m/%Y %H:%M")
    #             orig_dep_time = datetime.strptime(f'{service.date} {service.time}', "%d/%m/%Y %H:%M")

    #             delay_mins = int((est_dep_time - orig_dep_time).total_seconds() / 60)
    #             remaining_minutes = round((est_dep_time - now).total_seconds() / 60)

    #             num = None
    #             # Check windows for notifications
    #             if est_dep_time - timedelta(minutes=15, seconds=30) <= now <= est_dep_time and not service.notified_15:
    #                 num = remaining_minutes
    #                 service.notified_15 = True
    #             elif est_dep_time - timedelta(minutes=5, seconds=30) <= now <= est_dep_time and not service.notified_5:
    #                 num = remaining_minutes
    #                 service.notified_5 = True

    #             if num is not None:
    #                 status = "will depart" if service.estimated_dep else "is scheduled to depart"
    #                 msg_out = f'The {service.time} from {service.start.name} to {service.dest.name} {status} in *{num}* minutes'
    #                 if service.platform: msg_out += f' from platform {service.platform}'
    #                 if delay_mins > 0: msg_out += f' ({delay_mins}m delay - {service.estimated_dep})'
    #                 msg_out += '.'
    #                 if not service.notified_5:
    #                     msg_out += ' Get drinking!'
    #                 else:
    #                     msg_out += ' Down your drink now!'
    #                 if service.rid and not service.notified_5: msg_out += f'\n\nTrack this train: {service.get_nr_link()}'
    #                 send_message(msg_out, seed=service.seed)
    #         except: continue

    # last_messages_tick = time.time()

# except Exception as e:
#     print(f"Main Loop Crash: {e}")
#     send_message(f"CRITICAL ERROR: {e}\n{traceback.format_exc()}", True)
# finally:
#     print("Stopping... Waiting for pending messages to send.")
#     message_queue.put(None) # Signal worker to stop
#     # msg_thread.join()       # Wait for worker to finish
#     consumer.close()
#     print("Shutdown complete.")
