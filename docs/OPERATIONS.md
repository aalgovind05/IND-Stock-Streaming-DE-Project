# Operations and debugging guide

## Status

On 2026-12-22 the user reported project completion and planned to merge dev into
main. The agent inspected cached `origin/dev` commit `986620e`, without refreshing
remote refs, merging, executing notebooks, or verifying cloud results. Earlier
review findings remain historical evidence; current project status is in AGENTS.md.

## Pipeline map

Angel One WebSocket -> producer -> Event Hubs -> `capture` Avro -> Databricks
bronze -> silver -> gold.

| Stage | Code/reference | First evidence to check |
| --- | --- | --- |
| Producer | `Producer/producer.py` | Subscription count, process/sender health, received/sent/drop counters, queue depth |
| Event Hubs | Existing Azure configuration | Incoming events and errors for the affected window |
| Capture | Container `capture` | New files, timestamps, partition/date prefix |
| Bronze | `Pipeline/bronze/01_bronze_ingest.ipynb` on cached dev | Auto Loader progress, source/schema/checkpoint paths, target freshness |
| Silver | `Pipeline/silver/02_silver_transform.ipynb` on cached dev | Validation/filter counts, duplicate handling, MERGE keys, target freshness |
| Gold | `Pipeline/gold/03_gold_aggregates.ipynb` on cached dev | SQL definitions, source coverage, grain, windows and latest results |

Verify final paths after merge. Feature presence does not validate delivery
guarantees, business formulas, deduplication keys, or successful execution.

## Configuration inventory

Record actual non-secret identifiers after reviewing merged notebooks/workspace.
Do not invent values or store credentials, keys, SAS URLs, connection strings,
passwords, tokens, or real data. Store secret references only.

| Item | Detail to record |
| --- | --- |
| Instruments | Actual SYMBOLS and mapping/version policy |
| Event Hubs | Namespace/hub name and routing assumptions |
| Capture | Container `capture`, storage account and exact source prefix |
| Databricks | Workspace identifier, runtime and required libraries |
| Access | Approved identity/credential reference and permission scope |
| Bronze | Catalog/schema/table or Delta path, checkpoint and schema locations |
| Silver | Target, checkpoint, validation rules, deduplication/MERGE keys |
| Gold | Targets, SQL grain/windows, late correction and rerun behavior |
| Scheduling | Actual job/task IDs, dependencies, triggers, owner; not verified here |
| Recovery | Retention limits, replay boundaries and restart procedure |
| Release | Merged commit, successful run IDs and validation timestamps |

Producer setting names: ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PIN,
ANGEL_TOTP_SECRET, EVENTHUB_CONN_STR, optional EVENTHUB_NAME, SYMBOLS,
SCRIP_MASTER_URL, PARTITION_BUCKETS, FLUSH_INTERVAL_S, MAX_BATCH_EVENTS, ALWAYS_RUN.
Check configuration privately; never dump secret files or environment variables.

## Incident triage

1. Record UTC/IST time window, affected instruments, last good commit/run, failing
   task, and redacted error. Do not copy real event payloads into Git or reports.
2. Find the earliest stale/missing stage, comparing the same window at each boundary.
   Inspect existing progress and recent changes before restarting components.
3. Form one testable hypothesis; reproduce synthetically where possible. Make a
   bounded fix and run relevant checks from TESTING.md.
4. For authorized recovery, validate downstream counts/freshness and record gaps.
   A green task alone does not prove complete or correct results.

| Symptom | Checks |
| --- | --- |
| No producer events | Intended calendar/session, subscription tokens, authentication expiry and reconnect errors |
| Received grows; sent stalls | Sender health, queue growth/drops, connection errors and batch limits |
| Hub receives; capture stale | Existing Capture status, destination prefix/access errors and expected capture cadence |
| Files exist; bronze stale | Exact source path, access, schema mismatch, progress, checkpoint continuity and trigger behavior |
| Bronze advances; silver stale | Body parsing, null/type/unit checks, quarantine/filter counts, checkpoint and MERGE exceptions |
| Gold stale/wrong | Task dependencies, source coverage, windows/timezone, duplicates, volume resets and late corrections |
| Duplicates after replay | Partial sends, source identity, MERGE match keys, changed checkpoints and replay scope |
| Pytest will not start | Use .venv-local explicitly; original .venv references a missing interpreter |

Inspect deployed triggers and schedules. Code containing readStream does not by
itself establish continuous execution; available-now runs may have finished.

## Safe recovery

- Preserve raw capture/bronze evidence. Do not edit source files to bypass errors.
- Record code version, paths, checkpoint/schema locations and progress first.
- Do not delete checkpoints, truncate targets, change checkpoint paths or start
  competing writers as generic fixes; these can change replay scope and duplicate data.
- Before intentional replay, define file/time scope, validated identity, target
  writes, downstream corrections and rollback. Obtain necessary cloud authorization.
- Inspect actual write behavior; MERGE presence alone does not prove idempotence.
- Reconcile pending, filtered, quarantined, duplicate and late rows. Layer counts
  need not match without accounting for each of these categories.

## Merge handoff

This guide does not perform the user's planned merge.

1. Inspect the working tree, refresh references when authorized/network is available,
   and compare actual latest dev/main histories.
2. Review incoming source and notebook outputs for secrets/real data. Zero stored
   outputs does not prove that notebook source is secret-free.
3. Preserve current instructions/docs/tests during conflict resolution. Confirm
   final notebook paths and review earlier main Pipeline files before removing any.
4. Validate notebook JSON, relevant synthetic tests, configuration references and
   diff checks. Validate Spark/SQL in the intended runtime when authorized.
5. Record merged commit and actual run evidence. Use the user's Git identity with
   no AI co-author attribution, per their stated preference.

## Verification limits

This update is documentation-only. No cloud checks or runtime tests were run.
Prior producer tests do not certify Databricks, orchestration, completeness,
metric accuracy, replay, or resolution of historical producer reliability findings.
