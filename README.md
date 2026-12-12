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
For the Darwin timetables, you will need to set up a GCP bucket for these to be transferred into periodically, which can be done in the rail data marketplace (Timetable->Data Files->File Transfers). Azure and AWS are also options, but are not yet implemented in this project.

The allocation and consist tracker also requires `ALLOC_CONSIST_KAFKA_GROUP_ID`, `ALLOC_CONSIST_KAFKA_SASL_USERNAME`, and `ALLOC_CONSIST_KAFKA_SASL_PASSWORD`.

### Running multiple trackers in parallel
Rail Data Marketplace Kafka only allows a single active consumer connection per account, so two trackers can't each open their own `Consumer`. There are two ways to deal with this, depending on how isolated you want the trackers to be.

**Simple mode: one process, shared connection.** Construct a single `uk_train_tracker.kafka_feed.SharedKafkaConsumer` subscribed to every topic you need, and pass it as `feed=` to each tracker/coordinator instead of letting each one open its own connection. See [examples/pub_crawl_with_units.py](examples/pub_crawl_with_units.py) for a worked example. Good for trying things out, but a crash or restart of one tracker takes the other down with it, and both share one WhatsApp number/process.

**Independent processes: a Kafka relay.** For the pub crawl bot and the unit allocation tracker to run as fully separate, independently restartable processes/containers (e.g. with their own WhatsApp numbers and crash isolation), run `python -m uk_train_tracker.kafka_relay` once as a small always-on service. It owns the one real Kafka connection and re-broadcasts every message over a plain TCP connection (`KAFKA_RELAY_HOST`/`KAFKA_RELAY_PORT`, no external dependencies - stdlib sockets only) to any number of client processes. Each tracker script then points at the relay instead of Kafka directly, e.g.:

```sh
python examples/pub_crawl_bot.py --kafka_relay_host localhost ... # no Kafka creds needed
python examples/google_sheets_and_whataspp_units.py --kafka_relay_host localhost ... # different WhatsApp number
```

Under the hood this uses `uk_train_tracker.relay_feed.RelayFeedConsumer`, which exposes the same `register_handler(topic, handler)` interface as `SharedKafkaConsumer`, so trackers don't need to know or care whether they're fed directly from Kafka or via the relay. This is the architecture used by the provided `docker-compose.yml` (see below) and is the recommended way to run the pub crawl bot and unit tracker side by side in production, since only the relay service needs the real Kafka credentials.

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

If you'd rather run a single simpler example directly (no relay, no isolation - see "Simple mode" above), use the `simple` profile's `app` service, which gets the full `.env` (including Kafka creds):

```sh
docker compose --profile simple run --rm app examples/pub_crawl_with_units.py \
  --service_spreadsheet_name "Pub Crawl" --service_sheet_name Services \
  --unit_spreadsheet_name "Pub Crawl" --unit_sheet_name Units \
  --whatsapp_number 447...@c.us
```

Swap the script/arguments in the `command` to run any other example.

