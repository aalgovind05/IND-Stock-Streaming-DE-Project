# Project review — 2026-12-15

## Scope

Update (2026-12-17): the user confirms events are arriving in Event Hubs and the
`capture` container is collecting Avro files. This supersedes earlier planned-only
cloud status below. The agent has not inspected the resources/files. Databricks
is next. Pytest 9.2.0 is installed in `.venv-local` with Python 3.13.9: five
synthetic tests passed; `pip check` found no broken requirements. See `TESTING.md`.
The following review records the original 2026-12-15 findings.
Reviewed application source, Docker/configuration files, dependency pins,
instructions, and repository inventory. Secret files and log contents were not
read. No downstream pipeline or pre-existing tests were found. This is a local
code review, not production certification.

## Implemented process
1. Load Producer/.env, preserving process overrides. Required variables:
   ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PIN, ANGEL_TOTP_SECRET,
   EVENTHUB_CONN_STR. EVENTHUB_NAME is optional with an EntityPath connection string.
2. Fetch the instrument master and resolve NSE -EQ symbols. Missing symbols warn;
   partial universes run, while an empty universe stops startup.
3. Start the sender and wait for the configured weekday market-hours gate.
4. Authenticate using TOTP and subscribe to NSE cash tokens in WebSocket QUOTE mode.
5. Select token/symbol, sequence, timestamps, prices, quantities, and daily volume
   into JSON. Unknown tokens get null symbols. Queue capacity is 200,000 events.
6. Group by token modulo bucket count. Flush at 500 events or one second by default;
   split into SDK-sized batches. Retry each group up to three application attempts.
7. Reconnect after session failures. Termination requests closure and waits up to
   30 seconds for the daemon sender.

## Findings
| Priority | Finding | Follow-up |
| --- | --- | --- |
| High | Queue overflow/exhausted sends discard data; queue is volatile. | Define acceptable loss and durable recovery. |
| High | Retrying a partially sent group can resend accepted batches. Counters do not establish unique delivery. | Test partial failures and implement validated downstream idempotency. |
| High | Sender initialization/loop failures can leave ingestion running. | Supervise sender health and fail visibly. |
| High | SDK units, QUOTE fields, timestamps, and sequence scope are unverified. | Validate authoritative contracts and authorized integration evidence. |
| High | Producer projects fields before persistence. | Define raw boundary and preserve received bodies in bronze. |
| High | Log files are already tracked; contents were not inspected. | Review/redact before sharing; ignore rules do not untrack existing files. |
| Medium | Gate is weekdays 09:00 through the entire 15:35 minute without holidays. | Define intended coverage and exchange calendar. |
| Medium | Reconnect watchdogs may outlive sessions. | Add session-scoped cancellation and reconnect tests. |
| Medium | Instrument fetch lacks HTTP status/shape checks and retry policy. | Validate response and universe completeness. |
| Medium | Numeric config/token shape is unvalidated. | Validate startup settings and quarantine malformed events. |
| Medium | Single oversize events retry groups without quarantine. | Test batch boundaries and permanent errors. |
| Medium | Timed daemon shutdown can leave unsent data. | Test slow sends and recovery. |
| Medium | Session/error details can enter logs. | Redact upstream details and review SDK logging. |
| Medium | Dependency pins/container compatibility unverified. | Validate in a controlled build environment. |

## Planned downstream design
Event Hubs Capture into ADLS Gen2 is proposed, not deployed by this repository.
Confirm the Capture Avro envelope: body would contain producer JSON, not an Avro
quote schema. Bronze preserves body bytes, available transport metadata, source
file, and ingestion metadata, with checkpointed processing.

Silver validates schema, normalizes event time and numeric types, quarantines bad
records, and handles duplicates, replay, and late arrivals. Gold SQL documents
quote-based metrics and windows. Do not sum cumulative volume or infer exact trade
VWAP. Reconcile counts, drops, duplicates, and quarantines across all boundaries.

## Delivery sequence
1. Define synthetic contract, validated field units, and configuration checks.
2. Test/fix retries, partial delivery, overload, sender supervision, and shutdown.
3. Define durable replay, identity, schema evolution, and reconciliation.
4. Prepare reviewable Capture/ADLS configuration without provisioning.
5. Implement synthetic Avro fixtures and checkpointed bronze ingestion.
6. Implement silver transformations and SQL gold with targeted pytest coverage.
7. With explicit authorization, validate broker → hub → ADLS → Databricks,
   including replay, duplicates, late events, and failure recovery.

## Verification boundary
Local tests extract selected functions using AST without importing the
credential-loading producer. They exercise selected current behavior only.
Live market accuracy, SDK contract/compatibility, market calendar, Docker,
Azure delivery/Capture, ADLS permissions, and Databricks remain unverified.

## Review check results
- Five synthetic pytest cases passed using the existing Anaconda Python:
  `& 'C:/Users/aalgo/anaconda3/python.exe' -m pytest -q`.
- The workspace `python` command failed because .venv points to a missing Python
  3.12 executable. Repair/recreate the environment before using it for development.
- `git diff --check` passed; Git reported line-ending and global-ignore access warnings.
- Tests cover field preservation, missing tokens, unknown symbols, routing keys,
  retry success, and exhausted-send accounting. Partial-batch failure, reconnect,
  thread supervision, overload, shutdown, and external integrations are not tested.
- Added ignore rules for future logs, producer.env/env variants, local environments,
  and common data artifacts. Existing tracked logs remain tracked; runtime producer
  behavior was not modified and no commit or cloud change was made.
