# Azure data engineering and AI collaboration playbook

Read `AGENTS.md` first for project rules and current state. Apply the procedures
relevant to the task and scale effort to the change. This is a referenced project
document, not an automatically installed agent skill.

## Frame the work

- Inspect relevant source, tests, instructions, and working-tree changes.
- Define the problem, affected pipeline stage, expected behavior, and measurable
  acceptance criteria before implementation.
- Distinguish implemented behavior, proposals, assumptions, and unknowns. Verify
  uncertain or changing SDK/service behavior against authoritative documentation.
- Prefer a simple design appropriate to the current 7-10 stock workload. Justify
  additional infrastructure with requirements or measurements.
- Continue authorized local work independently; clarify only material decisions
  that repository evidence and existing instructions cannot resolve.

## Define data contracts

Document these before changing producer fields, ingestion readers, or tables:

| Aspect | Required definition |
| --- | --- |
| Identity | Source, exchange, token, symbol mapping, session scope |
| Schema | Names, types, nullability, version, evolution policy |
| Numbers | Verified price/quantity units, precision, valid ranges |
| Time | Timestamp units, event/ingestion time, timezone, session calendar |
| Ordering | Verified sequence scope and ordering guarantees |
| Duplicates | Validated identity, deduplication scope and retention |
| Invalid records | Validation rules, quarantine reasons, recovery procedure |
| Provenance | Available transport metadata, source file, ingestion/run IDs |

Use synthetic examples. Do not infer SDK contracts from field names. Define
unknown-token handling, stale events, instrument mapping changes, nulls,
cumulative-counter resets, and corrections.

## Build reliable ingestion

- Validate required configuration and numeric bounds before opening connections.
- Validate instrument-master HTTP responses and response shape; define whether
  partial symbol resolution is acceptable.
- Bound queues/batches and define overload behavior. Establish acceptable loss
  with the user; a volatile queue does not establish lossless ingestion.
- Separate transient from permanent failures. Bound retries/backoff and test
  partial-batch success, ambiguous delivery, and oversize single events.
- Treat uncertain sends as possible duplicates. State actual delivery semantics;
  never claim end-to-end exactly-once without evidence.
- Supervise sender health, scope watchdogs to sessions, and test reconnect/shutdown.
  Define durable replay and what survives process failure.
- Review routing stability, ordering scope, and skew when changing partitioning.
  Routing buckets do not configure physical Event Hubs partitions.

## Implement the lakehouse in explicit stages

### Bronze

Keep bronze raw. For the planned Capture path, verify the Avro transport envelope
and decode its body separately. Preserve received body bytes and available source
metadata. Document checkpoints, restart behavior, replay, and retention. The
producer currently sends JSON; Capture Avro would be its transport envelope.

### Silver

Use Python/PySpark for complex transformations unless the task establishes another
language. Apply explicit schemas, verified units, decimal prices, event-time
normalization, and instrument mappings. Quarantine bad records with reasons.
Define deduplication, replay, late-arrival policy, and events outside the allowed
window. Explain how watermarks and state retention affect correctness. Make
reruns idempotent using a justified identity and write strategy.

### Gold

Use SQL for gold aggregations. Document grain, keys, window boundaries, timezone,
eligible records, null handling, late corrections, and calculation definitions.
Never sum cumulative daily volume across quote snapshots. Handle resets and
corrections when deriving interval deltas. Label quote-derived OHLC clearly;
do not claim exact trade VWAP or a complete trade ledger from quote snapshots.

## Test with synthetic evidence

- Use Python pytest for meaningful behavior checks. Isolate network, credentials,
  clocks, and SDK clients. Never run the live producer as a test.
- For contracts/transforms, cover relevant malformed values, nulls, units,
  timestamps, unknown instruments, and schema changes alongside valid input.
- For reliability changes, test the affected failure path: partial sends, retry
  exhaustion, overflow, sender failure, reconnect, or shutdown.
- For aggregates, use hand-calculated fixtures covering duplicates, out-of-order
  events, window edges, and cumulative-volume resets/corrections.
- Verify reconciliation and idempotent replay where applicable. Unit tests do not
  prove live market completeness or installed SDK compatibility.
- Run targeted checks first; broaden only when changes or failures justify it.
  Documentation-only edits require document/diff checks, not new runtime tests.
- Record exact commands, outcomes, interpreter/environment, and verification
  limits. Never report skipped or unavailable checks as passed.

## Prepare for operations

- Define received/accepted/rejected counts, queue depth, send attempts/failures,
  known drops, lag, duplicates, quarantine counts, and freshness. Distinguish send
  attempts from uniquely persisted events.
- Reconcile stages over defined windows, accounting for pending, filtered,
  duplicated, quarantined, and late records. Explain discrepancies.
- Document failure symptoms, restart, replay, checkpoint recovery, and verification
  of recovery. Do not delete checkpoints as a generic troubleshooting step.
- Keep secrets out of code, fixtures, logs, output, and Git. Redact upstream
  responses and consider third-party SDK logging. Check tracked files as well
  as ignore rules.
- Cloud designs should document access scope, identities, retention, networking,
  and cost drivers. Apply least privilege. Follow AGENTS.md restrictions on
  provisioning, deployments, and billing changes.

## Work with AI as an engineering partner

- Ground conclusions in inspected files, test evidence, or authoritative sources.
  Label assumptions and proposals; never invent resources, successful runs,
  quality results, or delivery guarantees.
- Make bounded, reviewable changes and preserve unrelated user work. Do not
  publish credentials or real market data.
- Update affected contracts, decisions, and operational instructions with behavior
  changes. Record material tradeoffs in `docs/`.
- Keep current project memory in AGENTS.md and reusable procedures here. Update
  resolved findings so the documents do not contradict the implementation.
- Report the outcome, changed files, checks, remaining risks, and next dependency.
  Complete tasks against their acceptance criteria and declared scope.

## Completion checklist

1. Intended behavior and relevant failure behavior meet acceptance criteria.
2. Contracts/docs match the implementation and bronze remains raw.
3. Relevant checks passed, or failures and limitations are clearly stated.
4. No secrets, real data, unrelated changes, or unauthorized cloud actions added.
5. Remaining gaps are recorded; readiness claims have supporting evidence.
