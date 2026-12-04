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

### Environment
- Python environment details are outlined by [pyproject.toml](pyproject.toml)
- For some examples, you will need to install the packages in the 'examples' dependency group

## Examples
Examples of how to use the tracker are shown in [examples](examples).
These can require additional environment variables to be set if using google sheets, whatsapp and/or slack integrations.

[file_and_slack_units.py](examples/file_and_slack_units.py) tracks units listed in a local text file (see [units.txt.example](examples/units.txt.example)) and posts alerts to Slack. It needs `SLACK_BOT_TOKEN` (a bot token with the `chat:write` scope, with the bot invited to the channel):
```
python examples/file_and_slack_units.py --units_file units.txt --slack_channel C0123456789
```

[sheets_whatsapp_and_file_slack_units.py](examples/sheets_whatsapp_and_file_slack_units.py) combines the Google Sheets/WhatsApp and file/Slack examples using a **single Kafka consumer**, for when only one consumer group is available (running two trackers with the same group ID would split messages between them). Units from the sheet alert to WhatsApp, units from the file alert to Slack (a unit in both alerts to both):
```
python examples/sheets_whatsapp_and_file_slack_units.py --spreadsheet_name "My Sheet" --sheet_name Units --whatsapp_number 447700900000 --units_file units.txt --slack_channel C0123456789
```
