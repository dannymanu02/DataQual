# Changelog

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
