# UK Train Tracker

A Darwin based python tool to track any passenger train on the UK network.

## Pre-requisites

### Rail Data
You will need to have a [Rail Data Marketplace](https://raildata.org.uk/) account. This is free but will require approval which can take up to a few days.

Once you have an account, you need to subscribe to the following data sources:
- [Darwin Real Time Train Information](https://raildata.org.uk/dashboard/dataProduct/P-d3bf124c-1058-4040-8a62-87181a877d59/overview)
    - You can also use [Darwin Real Time Train Information (Push)](https://raildata.org.uk/dashboard/dataProduct/P-3f10bf96-d8e8-4041-aa5e-d75d82c45c4e/overview), please review which license is more suited to your use case
- [Reference Data](https://raildata.org.uk/dashboard/dataProduct/P-c73f0d2a-c233-497d-846b-8354e2cac326/overview)
- [Query Services and Service Details](https://raildata.org.uk/dashboard/dataProduct/P-9a4b5235-d06a-483d-b12f-7d0d95b06b18/overview)
- [NationalRail Knowledgebase Stations (JSON) - Prod](https://raildata.org.uk/dashboard/dataProduct/P-9c97bd03-e2f2-462d-860a-5bec92700c2d/overview)
- [Timetable - Full Refresh - Daily](https://raildata.org.uk/dashboard/dataProduct/P-1caaf2e8-3d5e-466d-8bf8-06d97e675bef/overview)
- [Timetable - Changes Only - Daily](https://raildata.org.uk/dashboard/dataProduct/P-3d4135a7-e43d-4470-966c-f555abceb0f4/overview)

Once subscribed, you will need to populate the relevant environment variables, which are listed in [.env.example](.env.example).
For the Darwin timetables, you will need to set up a GCP bucket for these to be transferred into periodically, which can be done in the rail data marketplace (Timetable->Data Files->File Transfers). Azure and AWS are also options, but are not yet implemented in this project. If the daily full timetable for today is missing (e.g. the transfer has stopped), the trackers fall back to Network Rail's [SCHEDULE feed](https://publicdatafeeds.networkrail.co.uk) if `NETWORK_RAIL_USERNAME` and `NETWORK_RAIL_PASSWORD` are set (the weekly full extract plus the daily updates since, downloaded only when needed and rechecked every 3 hours), then to `weekly/<GCP_TIMETABLE_BLOB_NAME>` in the same bucket if present (e.g. a manually uploaded copy), then to the newest daily timetable already downloaded, and log an error once a day.

The allocation and consist tracker also requires `ALLOC_CONSIST_KAFKA_GROUP_ID`, `ALLOC_CONSIST_KAFKA_SASL_USERNAME`, and `ALLOC_CONSIST_KAFKA_SASL_PASSWORD`.

### Running multiple trackers in parallel
Rail Data Marketplace Kafka only allows a single active consumer connection per account, so the pub crawl bot and the unit allocation tracker can't each open their own `Consumer`. Instead, run `python -m uk_train_tracker.kafka_relay` once as a small always-on service. It owns the one real Kafka connection and re-broadcasts every message over a plain TCP connection (`KAFKA_RELAY_HOST`/`KAFKA_RELAY_PORT`, no external dependencies - stdlib sockets only) to any number of client processes. Each tracker script then points at the relay instead of Kafka directly, e.g.:

```sh
python examples/pub_crawl_bot.py --kafka_relay_host localhost ... # no Kafka creds needed
python examples/google_sheets_and_whataspp_units.py --kafka_relay_host localhost ... # different WhatsApp number
```

Under the hood this uses `uk_train_tracker.relay_feed.RelayFeedConsumer`, which exposes the same `register_handler(topic, handler)` interface as `uk_train_tracker.kafka_feed.SharedKafkaConsumer` (the thing `kafka_relay` uses internally to own the real connection), so trackers don't need to know or care whether they're fed directly from Kafka or via the relay. This lets the pub crawl bot and unit tracker run as fully separate, independently restartable processes/containers - each with its own WhatsApp number and only the credentials it actually needs - which is exactly what the provided `docker-compose.yml` does (see below).

### Unit allocation data in the pub crawl bot
`examples/pub_crawl_bot.py` uses physical unit numbers from the Allocation & Consist feed to tailor the themed message to the train class, and includes available coach count and toilet information in departure alerts. Unit numbers are not appended to the message. Formations are looked up by the service's UID and date. Every formation seen is persisted to a local SQLite file (`--formation_db`, default `data/formations/formations.sqlite3`, on the `pub-crawl-data` named volume in `docker-compose.yml`, which also caches the downloaded CIF timetable so restarts don't redownload it), so services added to the sheet later or after a restart still get matched; entries more than 2 days old are pruned. Pass `--no-include_allocation_data` to disable this. This is best-effort: consist data for a given service may not have been published yet (or at all) when the alert fires, in which case the alert is sent as normal with no allocation info appended. If you're not using `--kafka_relay_host`, this opens one extra Kafka connection shared between the Darwin and Allocation/Consist topics (so it still only counts as a single consumer connection); you'll also need `ALLOC_CONSIST_KAFKA_GROUP_ID`/`ALLOC_CONSIST_KAFKA_SASL_USERNAME`/`ALLOC_CONSIST_KAFKA_SASL_PASSWORD` set.

Add an optional `OUTBOUND` checkbox column to the journey sheet and check it for the journey to the first pub. When the next service is checked, its "Your next service..." notification is skipped; its 15/5-minute departure alerts still run. The 15-minute alert includes scheduled intermediate calling points between the selected start and destination when service details are available. The bot asks Gemini not to mention drinking for those alerts and rejects common drink references; if it cannot produce a suitable line, it sends the plain train update. Unchecked or absent values retain the usual drinks timing rule. Checkbox changes are picked up on the next sheet sync; alerts already queued retain the value they had when queued.

After the initial sheet load, if an added or replacement row becomes the next service, the bot announces the change once. OUTBOUND services do not produce this change notification.

Services added before their travel date are retried on each sheet sync once that date arrives if their UID or RID is still missing. Retries use the full timetable (including the weekly fallback) as well as daily amendments, and refresh missing station mappings.

### Debug WhatsApp number
Both `examples/pub_crawl_bot.py` and `examples/google_sheets_and_whatsapp.py` support `--debug_whatsapp_number <number>` (reusing the same `WHATSAPP_INSTANCE_ID`/`WHATSAPP_API_TOKEN` Green API instance/token, just a different target number), which sends any `ERROR`-level log message raised anywhere in the process to that number. Repeats from the same line of code are sent at most once every 10 minutes, with a count of how many were muted. Add `--debug_internal_state` as well to also send a diff of the app's own high-level state (per service: resolved UID/RID, whether Darwin data has arrived, which alerts have been sent, unit allocation if `--include_allocation_data` is on, and when it'll be treated as finished; plus the current pub crawl theme) to that number whenever it changes - this is always logged locally regardless of the flag, so you don't need the flag just to see it in the logs.

### Environment
- Python environment details are outlined by [pyproject.toml](pyproject.toml)
- For some examples, you will need to install the packages in the 'examples' dependency group

## Examples
Examples of how to use the tracker are shown in [examples](examples).
These can require additional environment variables to be set if using google sheets and/or whatsapp integrations.

## Running with Docker
A `Dockerfile` and `docker-compose.yml` are provided. Copy `.env.example` to `.env` and fill it in, place your Google service account JSON at `service_account.json` (if using the Sheets integration), then build and run:

```sh
docker compose build
docker compose up -d
```

This runs three independent services, each restartable/deployable on its own, with only the credentials each one actually needs:
- `kafka-relay`: owns the single real Kafka connection and relays it over TCP (only needs the `DARWIN_KAFKA_*`/`ALLOC_CONSIST_KAFKA_*` creds).
- `pub-crawl-bot`: the train-tracking WhatsApp bot (its own WhatsApp number + Gemini + Sheets creds, no Kafka creds).
- `unit-tracker`: the physical unit allocation tracker (a *different* WhatsApp number + Sheets creds, no Kafka or Gemini creds).

Fill in `PUB_CRAWL_SPREADSHEET_NAME`/`PUB_CRAWL_SHEET_NAME`/`PUB_CRAWL_WHATSAPP_NUMBER` and `UNIT_TRACKER_SPREADSHEET_NAME`/`UNIT_TRACKER_SHEET_NAME`/`UNIT_TRACKER_WHATSAPP_NUMBER` in `.env` for the two trackers' target sheets/numbers.

