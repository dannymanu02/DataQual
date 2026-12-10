# DataQual version roadmap

Build and validate one version at a time. Every version gets tested code,
documentation, a changelog entry, a GitHub commit and a version tag. Later
milestones are plans, not claims about the current release's capabilities.

| Version | Outcome | Acceptance criteria |
| --- | --- | --- |
| **0.1.0 — foundation** | Source-independent record validation | Consumer contracts, event model, null/range/custom rules, Python/file/SQL snapshots, durable SQLite incidents, replay tests, installable wheel |
| **0.2.0 — continuous ingestion (implemented)** | Observe changes independently of batch pipelines | Connector lifecycle and atomic acknowledgments, durable checkpoints, explicit delivery guarantees, SQL append-only polling with tested constraints, completed-file discovery, graceful shutdown and recovery tests |
| **0.3.0 — state and correction (implemented)** | Track quality as explicit sequenced events arrive | Stable/composite record keys, ordered full-image updates/deletes, replay/conflict handling, uniqueness, incremental record counts, incident resolution, out-of-order/crash tests |
| **0.4.0 — pipeline readiness (implemented)** | Gate a consumer partition against known state and explicit completion barriers | Partition membership, minimum rows, revision-bound completion, pending announcements, DST-aware deadlines, pending/blocked/ready/stale states, cross-partition invalidation, fail-closed `require_ready()` |
| **0.5.0 — production adapters** | Connect to existing infrastructure | Debezium envelope adapter, Kafka integration, transaction/offset handling, one orchestration integration, operational metrics and opt-in alerts |
| **Later — discovery** | Help users author contracts | Profiling, rule suggestions, statistical drift, measured false-positive rates; explicit acceptance before inferred rules block data |

## First PyPI release gate

Target a small usable alpha after v0.1 is reviewed in a real workflow; do not wait
for every planned connector. First demonstrate that a user can install a clean
wheel, write a consumer contract, inspect an incident, and understand the limits.

Before publishing:

- Confirm `dataqual-engine` as the distribution name and recheck availability.
- Validate documentation/examples and test a real user dataset privately.
- Confirm supported Python versions via GitHub CI and review dependency metadata.
- Complete clean-environment wheel and source-distribution installation tests.
- Configure PyPI ownership and Trusted Publishing; exercise TestPyPI first.
- Publish an alpha with explicit guarantees; never advertise unimplemented readiness.

## Design constraints

- No database-specific types in events or rules.
- No heavyweight connector dependency in the core installation.
- No timestamp polling marketed as reliable CDC. Address late commits, ties,
  updates, deletes, and restart behavior explicitly before offering guarantees.
- No claims of exactly-once processing without transactional evidence.
- No inference that passing observed records means an entire delivery is complete.
- No automatic repair or modification of source records in observe mode.
