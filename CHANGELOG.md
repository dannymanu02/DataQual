# Changelog

## 0.4.0 — 2026-12-10

- Opt-in `ReadinessDataQual` with per-consumer partition membership and readiness reports.
- `DeliveryPolicy` minimum rows, local-time deadlines, day offsets and explicit DST fold handling.
- Revision-bound producer completion barriers and a fail-closed `require_ready()` pipeline gate.
- Durable pending-change announcements, idempotent acknowledgment and restart recovery.
- Completion invalidation on updates/deletes, partition moves and cross-partition quality changes.
- Conservative namespace-wide pending protection for dataset-wide uniqueness checks.
- Atomic state, readiness and checkpoint mutations; stale completion/gate tokens are rejected.
- Readiness documentation, runnable pipeline demo and deadline/recovery tests.

Readiness covers processed/announced changes and explicit completion assertions.
It does not freeze the external source or infer CDC lag. Existing stateless and
stateful APIs remain supported; readiness contracts require a fresh version when
bootstrapping from earlier state without partition membership.

## 0.3.0 — 2026-12-08

- Opt-in `StatefulDataQual` with stable/composite record keys and explicit per-record sequences.
- Full-image inserts/updates and delete tombstones; lower-sequence events cannot overwrite current state.
- Persistent replay detection and explicit conflicts for reused IDs/equal sequences.
- `Unique` rules with indexed affected-group checks and incidents for all duplicate participants.
- Open/resolved incident lifecycle with correction, deletion and recurrence handling.
- Incremental active-record counts and current consumer-specific quality statistics.
- Atomic state, result, incident and checkpoint commits, including multi-consumer rollback.
- Typed key/value hashes without full record retention; explicit bootstrap/versioning rules.
- Randomized full-recomputation comparison, crash/restart tests and a runnable correction example.

Existing stateless APIs remain supported. Stateful processing requires sequenced
application/adapter events and SQLiteStore; built-in polling sources still do not
capture updates/deletes or provide record revisions. No partition readiness or CDC.

## 0.2.0 — 2026-12-08

- Continuous `Monitor.watch()` and single-poll execution with cooperative shutdown.
- Atomic checkpoints, results and incidents for all consumers of a delivery.
- Crash recovery, stable replay IDs, and revision checks against stale workers.
- Stream configuration binding to prevent silent consumer/source changes.
- Completed-file discovery with explicit `.done` markers and per-row resume.
- Append-only SQL polling with an integer primary key and explicit commit-order assumption.
- Credential-free stream metadata, pure `DataQual.evaluate()`, and connector protocols.
- Restart/crash/conflict tests, runnable monitoring demos, and operational guarantees.

Existing v0.1 APIs remain supported. SQLite stores gain an additive `streams`
table. No CDC, updates/deletes capture, incident resolution or partition readiness
is implied. SQL still requires producer-enforced commit ordering.

## 0.1.0 — 2026-12-08

First DataQual alpha, built around a source-independent event model.

- Consumer-specific contracts with dataset and optional source routing.
- Structured validation results and missing/null/range/custom-rule diagnostics.
- Rule exception isolation, warnings, and defensive copies for custom rules.
- Python iterable, CSV, JSON, JSONL and SQLAlchemy snapshot sources.
- SQLite result and incident persistence with replay-safe insertion.
- Tests, runnable examples, installable wheel/sdist, CI and a version roadmap.

Limits: no background monitoring, checkpoints, CDC, aggregate checks, incident
resolution, or partition readiness. SQL integration tested with SQLite only.
