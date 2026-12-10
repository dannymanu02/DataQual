# Architecture and decisions

```text
Python records / completed files / SQL snapshots
                    |
                 DataEvent
                    |
       route by dataset and optional source
                    |
           consumer-specific Contract
                    |
          independent record-level Rules
                    |
             ValidationResult
                    |
          optional ResultStore protocol
                    |
              SQLite incidents
```

`DataEvent` is the integration boundary. An external adapter can yield events
without extending the engine. Event time is timezone-aware; detection time is
recorded separately. Insert and snapshot events need an after record; update
events may include before values; delete events need a before record and no after.
Source metadata is available on the input event but not automatically persisted.

The snapshot connector abstraction remains a synchronous finite iterable.
Version 0.2 adds `PollingSource` and `Monitor`: finite polls yield deliveries
containing replayable event IDs and JSON positions. The monitor uses pure
`evaluate()` and atomically saves every consumer result alongside the checkpoint.
It polls synchronously, with cooperative shutdown and revision checks to reject
stale acknowledgments. Asynchronous workers, broker acknowledgment and CDC
transaction boundaries remain future work. See [monitoring](MONITORING.md).

Rules return structured violations. The engine isolates exceptions and record
mutations per rule and continues evaluating other checks and consumers.
Version 0.3 adds opt-in StatefulDataQual and Unique: typed record-key hashes,
per-record sequences, tombstones and indexed unique-value membership are tracked
per consumer/source/version. Only previous and new duplicate groups are revisited;
active-record counts update by deltas. General statistical aggregates remain future work.

SQLite is the initial incident store, not the source database. The library never
writes to a monitored source. Results and incidents commit atomically per contract
evaluation, keyed by observation and contract version. Replaying the same identity
keeps the original stored result, while processing still returns a new evaluation.
Custom predicates should be deterministic. Callers must keep event identities
immutable and increment contract versions after semantic changes.

The original store APIs retain append-only observation history. StatefulDataQual
adds separate current-state tables and open/resolved incident lifecycle; it does
not rewrite old evaluations. Every state mutation and affected-neighbor incident
transition commits with the delivery's results/checkpoint. A replay ledger and
tombstones survive restarts. Nested public store writes are rejected to preserve
the outer transaction. See [stateful design limits](STATEFUL.md).

Retention, broader migrations and distributed scheduling need explicit design
before production use. The streams table and state tables are additive migrations.
Version 0.4 adds ReadinessDataQual: partition membership and opaque revisions bind
producer completion signals to evaluated state. Announced work is persisted before
queueing and acknowledged with event/checkpoint commits. Changed records and affected
duplicate groups invalidate completion. Readiness is computed transactionally from
membership, open blocking incidents, pending work, minimum rows and the current
deadline, with no cached ready verdict to become stale. See [readiness guarantees](READINESS.md).

## Important tradeoffs

- Full SQL snapshots prove source independence but are not incremental. Schedule
  them responsibly and choose isolation according to the source database.
- CSV conversion is explicit. Guessing types can change identifiers or hide errors.
- Raw values are excluded from built-in persisted diagnostics. Source event IDs
  provide a route to evidence under the user's own access controls.
- Deep-copying before each rule costs CPU but prevents a custom check from silently
  changing what the next consumer sees. Benchmark before optimizing this boundary.
- The package uses a `src/` layout, zero core runtime dependencies, and optional
  SQLAlchemy support. Distribution and import names differ because PyPI's
  `dataqual` distribution belongs to another project.
