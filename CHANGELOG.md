# Changelog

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
