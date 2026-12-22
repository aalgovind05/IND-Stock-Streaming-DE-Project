Rules for Indian stock market streaming data engineering project in Azure 

## Engineering playbook

For engineering tasks, read and apply the relevant procedures in [skills.md](skills.md).
AGENTS.md owns mandatory rules and current project memory. skills.md owns reusable
design, implementation, testing, operations, and AI collaboration procedures.

1. for avro injections and complex transformations,SQL for gold aggregations and Python pytest for tests 

2. Keep bronze raw. Never commit producer.env credentials or real Market data.

3. Don't provision Azure resources or change billing. The relevant tests and say what wasn't verified.
## Persistent project memory — updated 2026-12-22

Goal: a reliable Indian stock streaming project for roughly 7–10 stocks:
Angel One SmartAPI WebSocket ? Azure Event Hubs ? ADLS Gen2 ? Databricks
bronze/silver ? SQL gold aggregations. Use pytest for Python tests. The original
Avro/complex-transformation rule does not specify a language; Python/PySpark is
proposed for these steps, subject to the user's preference.

Implemented: Producer/producer.py authenticates with TOTP, resolves NSE cash
symbols, subscribes in QUOTE mode, selects callback fields into JSON, and sends
through a bounded queue and background Event Hubs sender. Ten stocks are configured
by default. Local settings come from Producer/.env; process variables win.

User-reported progress (2026-12-17): events are arriving in Event Hubs and the
storage container named `capture` is collecting Avro files. This cloud status
has not been independently inspected by the agent. Storage account, exact path,
access configuration, and actual file schema remain to be confirmed.

User-reported progress (2026-12-18): the Databricks connection is established,
and Databricks is successfully reading all currently available capture files.
This is user-confirmed cloud progress; the agent has not independently verified
file coverage, schema, read configuration, or output tables.

User-reported completion (2026-12-22): the project is complete. The user plans to
merge `dev` into `main` to combine Databricks notebooks with the producer under
`Pipeline/`. This update does not authorize a merge, deployment, or push, and the
agent has not performed those actions.

Repository evidence (2026-12-22): locally cached `origin/dev` at `986620e` contains
`Pipeline/bronze/01_bronze_ingest.ipynb`,
`Pipeline/silver/02_silver_transform.ipynb`, and
`Pipeline/gold/03_gold_aggregates.ipynb`. Bronze includes Auto Loader and schema/
checkpoint settings; silver includes checkpointing, deduplication and MERGE code;
gold includes table creation code. These notebook JSON files were inspected
without executing cells; no stored cell outputs were found. Cached references
were not refreshed from GitHub. This is not independent cloud validation or proof
of complete correctness. Verify final notebook paths after the planned merge.

For future debugging, use [docs/OPERATIONS.md](docs/OPERATIONS.md) for stage triage,
safe recovery, configuration inventory and merge handoff. Record actual non-secret
table/path/job identifiers and successful run evidence after merge. See
docs/PROJECT_REVIEW.md for historical findings; current status is recorded here.

Local tests: use `.venv-local/Scripts/python.exe -m pytest -q` and install test
dependencies from `requirements-test.txt`. The original `.venv` points to a
missing Python installation; `.venv-local` uses Python 3.13.9. This test environment
does not establish compatibility with the producer container or Databricks runtime.

### Mandatory working safeguards
- Keep bronze raw: preserve the received Event Hubs body and transport metadata.
  The producer currently projects fields; it does not retain the full broker feed.
- Never commit secrets, .env, producer.env, session tokens, or real market data.
  Use synthetic fixtures. Do not read or print secrets during routine reviews.
- Do not run the producer as a test: importing it loads required credentials;
  executing it can authenticate and publish real events.
- Do not provision Azure resources, deploy cloud workloads, or change billing
  without explicit authorization beyond repository analysis.
- Run relevant local checks and state what remains unverified. Mocked tests are
  not live integration evidence. No broker/Azure/Databricks checks ran in this review.
- Preserve user changes, including the existing deletion of claude.md.

### Accuracy requirements
- Verify SDK price/timestamp units, QUOTE fields, and sequence scope before treating
  _paise/_ms field names as a validated contract. Preserve integer prices in bronze;
  use explicit decimal types downstream.
- Define event time versus ingestion time, timezone, exchange calendar, window
  boundaries, late events, quarantine, schema evolution, replay, and checkpoints.
- Validate deduplication identity; sequence numbers are not proven globally unique.
- Daily volume is cumulative: never sum volume_day across quote snapshots. Define
  reset/correction handling for interval volume. Label quote-derived OHLC clearly;
  exact trade VWAP cannot be assumed from this feed.
- Partition keys are token modulo PARTITION_BUCKETS (default 8), not a declaration
  of eight physical hub partitions. Capture Avro would wrap the JSON event body;
  the producer does not currently emit Avro records.

### Earlier reliability findings to revalidate
Project completion does not prove these earlier findings are resolved. Revalidate
against the merged implementation before closing them.
Queue overflow/exhausted sends discard events; there is no durable recovery.
Partial-send retries can duplicate events. Sender failure is not propagated to
main. Market hours lack holidays. Reconnect watchdogs can outlive sessions. The
30-second daemon sender join does not guarantee draining. Resolve these before
claiming production readiness.
