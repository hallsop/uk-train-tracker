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
Some Rail Data Marketplace Kafka setups only allow a single active consumer connection per account. If you want to run more than one tracker at once (e.g. the pub crawl bot alongside the unit allocation tracker), construct a single `uk_train_tracker.kafka_feed.SharedKafkaConsumer` subscribed to every topic you need, and pass it as `feed=` to each tracker/coordinator instead of letting each one open its own connection. See [examples/pub_crawl_with_units.py](examples/pub_crawl_with_units.py) for a worked example, and populate `RAIL_DATA_KAFKA_GROUP_ID`, `RAIL_DATA_KAFKA_SASL_USERNAME`, and `RAIL_DATA_KAFKA_SASL_PASSWORD` in your `.env` (these are usually the same SASL credentials as the per-feed ones above, just with a dedicated group ID). This pattern also makes it straightforward to add further trackers in the future.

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
docker compose run --rm app examples/pub_crawl_with_units.py \
  --service_spreadsheet_name "Pub Crawl" --service_sheet_name Services \
  --unit_spreadsheet_name "Pub Crawl" --unit_sheet_name Units \
  --whatsapp_number 447...@c.us
```

Swap the script/arguments in the `command` to run any other example.

