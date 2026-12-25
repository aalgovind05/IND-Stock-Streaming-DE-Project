# IND Stock Streaming

A real-time market data pipeline for Indian equities. Live ticks from the Angel One feed flow through Azure Event Hubs into ADLS Gen2, then through bronze, silver and gold Delta tables on Databricks. Azure Data Factory starts the run, and quality gates stop bad data before it reaches the analytics layer.

<p align="center">
  <img src="docs/images/architecture.png" alt="Architecture: Angel One feed, Python producer in Docker, Azure Event Hubs with Capture, ADLS Gen2, Databricks bronze, silver and gold Delta tables, orchestrated by Azure Data Factory" width="100%">
</p>

## Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Follow one tick](#follow-one-tick)
4. [Tech stack](#tech-stack)
5. [Data model](#data-model)
6. [Design decisions](#design-decisions)
7. [Data quality gates](#data-quality-gates)
8. [Orchestration](#orchestration)
9. [Getting started](#getting-started)
10. [Repository structure](#repository-structure)
11. [Known limitations](#known-limitations)
12. [Roadmap](#roadmap)
13. [Security and cost control](#security-and-cost-control)
14. [Author](#author)

## Overview

The project ingests live trade ticks for ten NSE stocks and turns them into tables that analysts can query directly.

| Item | Detail |
| --- | --- |
| Stocks | AXISBANK, HDFCBANK, ICICIBANK, INFY, ITC, KOTAKBANK, LT, RELIANCE, SBIN, TCS |
| Market segment | NSE equities (exchange type 1) |
| Capture days | 17, 18 and 21 December 2026 |
| Bronze volume | 3,34,943 ticks |
| Compute | Databricks serverless |
| Catalog | Unity Catalog, catalog `ind_stock` |

The focus is correctness and repeatability: every layer can be rerun without creating duplicates, and every layer ends with a check that fails the job if the data is wrong.

## Architecture

1. **Angel One feed.** Streams a tick every time the price of a subscribed stock changes.
2. **Python producer in Docker.** Reads the feed and sends one JSON message per tick to Azure Event Hubs, adding a sequence number and an ingest timestamp.
3. **Azure Event Hubs with Capture.** Buffers the messages and writes them as Avro files to ADLS Gen2 in time or size windows.
4. **ADLS Gen2.** Holds the captured Avro files exactly as written.
5. **Bronze.** Databricks Auto Loader reads only new Avro files and appends them to a Delta table. The JSON payload is kept as a string.
6. **Silver.** Parses the JSON with an explicit schema, converts paise to rupees, adds UTC and IST timestamps and the company name, and removes duplicates with MERGE.
7. **Gold.** Builds 1-minute candles, a daily summary per stock, and a pipeline health table.
8. **Azure Data Factory.** Starts one Databricks job that runs the three notebooks in order.

## Follow one tick

The animation follows a single ICICIBANK tick, captured on 17 December 2026, from the feed to the gold tables.

<p align="center">
  <img src="docs/images/ind_stock_pipeline_flow.gif" alt="Animated walkthrough of one tick moving from the Angel One feed through the producer, Event Hubs, ADLS Gen2, bronze, silver and gold" width="100%">
</p>

The same tick as the producer sends it:

```json
{
  "source": "angelone",
  "token": "4963",
  "symbol": "ICICIBANK",
  "exchange_type": 1,
  "seq_no": 17268992,
  "exchange_ts_ms": 1797500261000,
  "ingest_ts_ms": 1797500261798,
  "ltp_paise": 165690,
  "last_qty": 23,
  "avg_price_paise": 165050,
  "volume_day": 8886663,
  "total_buy_qty": 488555.0,
  "total_sell_qty": 451103.0,
  "open_paise": 163890,
  "high_paise": 165840,
  "low_paise": 163010,
  "close_paise": 163330
}
```

And what silver makes of it:

| Source field | Silver column | Value |
| --- | --- | --- |
| `ltp_paise` 165690 | `ltp` (rupees) | 1,656.90 |
| `exchange_ts_ms` 1797500261000 | `exchange_ts_ist` | 2026-12-17 15:07:41 |
| `token` 4963 | `company_name` | ICICI Bank |
| `ingest_ts_ms` minus `exchange_ts_ms` | `ingest_lag_ms` | 798 |

## Tech stack

| Layer | Technology | Role |
| --- | --- | --- |
| Source | Angel One live market feed | Tick data for NSE equities |
| Producer | Python, Docker | Reads the feed, publishes JSON messages |
| Messaging | Azure Event Hubs, Event Hubs Capture | Buffering and Avro file delivery |
| Storage | Azure Data Lake Storage Gen2 | Landing zone, checkpoints and Delta storage |
| Processing | Databricks, PySpark, Auto Loader, Delta Lake | Ingestion and transformation, on serverless compute |
| Governance | Unity Catalog | Catalog, schemas, external locations, lineage |
| Orchestration | Azure Data Factory, Databricks Jobs | Runs bronze, silver and gold in order |
| Source control | Git, GitHub | Versioned notebooks |

## Data model

| Table | Grain | Contents |
| --- | --- | --- |
| `bronze.raw_ticks` | One row per Event Hubs message | `SequenceNumber`, `Offset`, `EnqueuedTimeUtc`, `body_str` (raw JSON), `source_file`, `ingested_at` |
| `silver.ticks` | One row per tick | Typed prices in rupees, volumes, `exchange_ts_utc`, `exchange_ts_ist`, `trade_date`, `ingest_lag_ms`, `company_name` |
| `silver.dim_stock` | One row per stock | Token, symbol and company name lookup |
| `gold.ohlc_1min` | One row per stock per minute | `open`, `high`, `low`, `close`, `tick_count`, `volume`, `pct_change`, `ma_5min` |
| `gold.daily_summary` | One row per stock per day | `open`, `high`, `low`, `close`, `total_volume`, `captured_ticks`, `first_tick_ist`, `last_tick_ist`, `prev_close`, `pct_change_vs_prev_close` |
| `gold.pipeline_health` | One row per stock per day | Tick count, delay statistics, first and last tick time |

All tables are Delta tables in the `ind_stock` catalog, in the `bronze`, `silver` and `gold` schemas.

## Design decisions

| Decision | Reason |
| --- | --- |
| Keep bronze raw | The JSON payload is stored unchanged, so any parsing mistake can be fixed by reprocessing. |
| Explicit schema in silver | A change in the source cannot silently change the table. A key that does not match produces nulls, which the quality gate catches. |
| Prices stored as decimal rupees | The feed sends integer paise. Dividing by 100 once, in one place, avoids rounding drift. |
| Tick identity is `token` + `seq_no` + `exchange_ts_utc` | The exchange restarts `seq_no` every trading day, so `token` + `seq_no` alone is not unique. This was found during validation: the same pair appeared on different days with different prices. |
| MERGE upsert with `foreachBatch` | A rerun inserts only ticks that are not already in silver. |
| `availableNow` trigger with checkpoints | The stream processes everything that is available and then stops, which keeps compute time short and runs restart-safe. |
| Gold rebuilt by overwrite | The tables are small, so a full rebuild is cheap, always correct and safe to repeat. |
| Daily open, high and low from feed fields | Capture sessions cover part of a trading day, so the minimum and maximum of captured ticks would not be the real day values. The feed sends the day values with every tick. |
| Quality gates raise errors | A failing assertion fails the job task, so a successful run means the data checks passed. |

## Data quality gates

Silver fails the task if:

- the table is empty,
- the number of rows differs from the number of unique `token` + `seq_no` + `exchange_ts_utc` keys,
- any row has no company name or no price.

Gold fails the task if:

- the total tick count in `ohlc_1min` differs from the row count of `silver.ticks`,
- any candle is invalid (high below low, or open or close outside the high and low range),
- any daily row has no company name.

Both layers also print a one-line summary of the counts, so each run leaves an auditable record.

## Orchestration

A Databricks job runs the three notebooks as dependent serverless tasks: `01_bronze_ingest`, `02_silver_transform` and `03_gold_aggregates`. An Azure Data Factory pipeline uses the Databricks Job activity to start that job. See the [Databricks Job activity documentation](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job).

The pipeline is safe to run repeatedly: Auto Loader tracks processed files in its checkpoint, silver uses MERGE, and gold overwrites. No schedule or event trigger is enabled, so runs happen only on demand.

## Getting started

### Prerequisites

- An Azure subscription with an Event Hubs namespace and an ADLS Gen2 storage account
- Event Hubs Capture enabled, writing Avro files to a container in the storage account
- A Databricks workspace with Unity Catalog, a storage credential and external locations for the container paths
- Angel One API credentials
- Docker

### Setup

1. Create the catalog and schemas:

   ```sql
   CREATE CATALOG IF NOT EXISTS ind_stock;
   CREATE SCHEMA IF NOT EXISTS ind_stock.bronze;
   CREATE SCHEMA IF NOT EXISTS ind_stock.silver;
   CREATE SCHEMA IF NOT EXISTS ind_stock.gold;
   ```

2. Provide the Angel One credentials and the Event Hubs connection string to the producer as environment variables. Do not commit them.
3. Update the storage paths and checkpoint locations at the top of each notebook to match your storage account.

### Run

1. Start the producer during NSE market hours:

   ```bash
   cd Producer
   docker build -t ind-stock-producer .
   docker run --env-file .env ind-stock-producer
   ```

2. Wait for Event Hubs Capture to write the first Avro file. The delay depends on your Capture time and size window.
3. Run the Databricks job, either from Databricks Workflows or from the Azure Data Factory pipeline.
4. Open the task output of silver and gold and read the quality gate summary lines.
5. Stop the producer when you have enough data.

## Repository structure

```text
IND-Stock-Streaming-DE-Project/
|-- README.md
|-- AGENTS.md
|-- skills.md
|-- requirements-test.txt
|-- Producer/                  Python producer, Dockerfile and dependencies
|-- Pipeline/
|   |-- bronze/01_bronze_ingest.ipynb
|   |-- silver/02_silver_transform.ipynb
|   |-- gold/03_gold_aggregates.ipynb
|-- tests/                     Synthetic producer tests
|-- docs/
    |-- OPERATIONS.md          Debugging and recovery guide
    |-- TESTING.md             Local test instructions
    |-- PROJECT_REVIEW.md      Historical review
    |-- images/
        |-- architecture.png
        |-- ind_stock_pipeline_flow.gif
```

The tree reflects the current main branch, including the merged Databricks notebooks. Azure Data Factory orchestration is configured in Azure; its pipeline JSON is not included in this repository.

## Known limitations

- **Capture sessions are partial days.** On 17 December the first captured tick is at about 12:42 IST, and on 18 December at about 13:45 IST. Candle and tick-count figures describe the captured ticks. The daily open, high and low use the feed's day fields. The daily close is the last captured price, and it equals the official close only when the last tick is at or after 15:30 IST.
- **`ingest_lag_ms` is not latency.** It compares the producer clock with the exchange timestamp. The two clocks are not synchronized and the offset differs by session: positive on 17 December and negative on 18 December. The `pipeline_health` table counts negative values separately.
- **Runs are batch-style.** The `availableNow` trigger processes available data and stops. The pipeline is not a continuously running stream.
- **The company lookup is maintained by hand.** A new stock needs a row in `silver.dim_stock`, and the silver quality gate fails until it is added.
- **Single market segment.** Only NSE equities are covered.

## Roadmap

- Synchronize the producer clock with NTP and measure true end-to-end latency
- Trigger runs when new Capture files arrive and add alerting on failure
- Unit tests for the transform functions and a CI check on pull requests
- A dashboard on top of the gold tables
- Continuous streaming mode for lower latency

## Security and cost control

- No credentials are stored in the repository. The producer reads them from environment variables.
- The token used by Azure Data Factory is limited to the Databricks `jobs` scope, has a short lifetime, and is deleted after use.
- Runs use serverless compute with the `availableNow` trigger, so compute stops when the work is done. Stop the producer and any running streams when you are not collecting data.

## Disclaimer

This project is for learning and portfolio purposes. It is not investment advice. Market data is subject to the terms of Angel One.

## Author

**Govind Aal**

- LinkedIn: [govind-aal](https://www.linkedin.com/in/govind-aal-4b2413279/)
- GitHub: [aalgovind05](https://github.com/aalgovind05)

## References

- [Capture events through Azure Event Hubs](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-capture-overview)
- [What is Auto Loader](https://docs.databricks.com/en/ingestion/auto-loader/)
- [Databricks Job activity in Azure Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job)
