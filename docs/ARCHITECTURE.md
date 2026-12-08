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

The initial connector abstraction is a synchronous finite iterable. This keeps
the first version small and directly testable. Acknowledgments, offsets,
transaction boundaries, backpressure, and asynchronous monitoring belong to
v0.2; the current `Source` does not promise those capabilities.

Rules return structured violations. The engine isolates exceptions and record
mutations per rule and continues evaluating other checks and consumers. No global
uniqueness or aggregate rule is exposed before stateful semantics exist.

SQLite is the initial incident store, not the source database. The library never
writes to a monitored source. Results and incidents commit atomically per contract
evaluation, keyed by observation and contract version. Replaying the same identity
keeps the original stored result, while processing still returns a new evaluation.
Custom predicates should be deterministic. Callers must keep event identities
immutable and increment contract versions after semantic changes.

The current store is an append-only observation history. It is not a current-state
model: a later corrected record creates a new observation and does not close prior
incidents. Retention, migrations, resolution and multi-process coordination need
explicit design before production use. A readiness cache is deliberately absent.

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
