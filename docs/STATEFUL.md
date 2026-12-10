# Stateful validation and incident resolution

Version 0.3 adds the opt-in `StatefulDataQual` engine. `DataQual` retains its v0.1/0.2
record-validation behavior. Both engines work with `run()`; stateful monitoring
requires a change source that supplies stable record identities and sequences.

```python
from dataqual import Contract, DataEvent, SQLiteStore, StatefulDataQual
from dataqual.rules import Range, Unique

with SQLiteStore("quality.sqlite") as store:
    quality = StatefulDataQual(store=store)
    quality.register(
        Contract(
            name="billing",
            dataset="orders",
            key=("id",),
            version="1",
            rules=(Range("amount", minimum=0), Unique(["reference"])),
        )
    )
    quality.process(
        DataEvent(
            source="orders-feed",
            dataset="orders",
            event_id="change-1",
            sequence=1,
            after={"id": 1, "amount": -5, "reference": "A"},
        )
    )
    quality.process(
        DataEvent(
            source="orders-feed",
            dataset="orders",
            event_id="change-2",
            sequence=2,
            operation="update",
            after={"id": 1, "amount": 10, "reference": "A"},
        )
    )
    assert quality.incidents() == []
    assert len(quality.incidents(status="resolved")) == 1
```

See [the restart and correction demo](../examples/stateful_corrections.py).

## Keys, sequences and event identity

Every stateful contract needs `key=("id",)` or a composite key such as
`key=("tenant_id", "order_id")`. Key fields must be present and contain Python
strings or integers; booleans, floats and nulls are rejected. Keys use typed
SHA-256 identities: integer `1` and string `"1"` are different records.

Every event needs `sequence`, a nonnegative signed 64-bit integer that increases
for each record within a source/dataset. Sequence is authoritative; event
timestamps do not determine order. A source offset can serve as sequence if it
provides this ordering for each record. Do not substitute wall-clock arrival time.
Offsets from different partitions are not interchangeable for one record.

- `insert`, `snapshot` and `update` apply a complete after-image. With a higher
  sequence they replace the tracked record; unknown keys can bootstrap from a
  complete update. Snapshot absence never implies deletion.
- `delete` needs the key in `before`, no `after`, and a sequence. It removes the
  active record, decrements the count, and resolves its incidents. A retained
  tombstone prevents an older event from recreating it. A newer insert can
  legitimately recreate it. Deleting an unknown key creates a tombstone with no
  decrement below zero.
- A lower sequence is recorded as `status="skipped", disposition="stale"` without
  changing current state or incidents. Stale events can be acknowledged by Monitor.
- A different event ID claiming the same sequence raises `SequenceConflictError`.
- Replay of the same event ID and payload returns the original evaluation with
  `disposition="replayed"`; it does not execute rules, update counts, or reopen
  incidents. The original result may fail even though a later correction resolved
  its incident. Use current incident queries for current quality.
- Reusing an event ID with a different operation, sequence, before or after raises
  `EventConflictError`. Transport metadata and timestamp changes do not affect
  replay identity. Event IDs must uniquely identify changes within a source/dataset.
- When an update includes `before`, its key must match the after-image. Represent
  a key change as delete + insert. The caller must enforce stable keys when before
  is absent. Before values other than the key are not used to validate prior state.

Events with missing/invalid identity or unsupported values raise before commit;
they are not acknowledged as quality failures. The stateful fingerprint accepts
JSON-like Python values: string-keyed mappings, lists/tuples, strings, integers,
booleans, floats and None. Normalize Decimal, datetime, UUID, NumPy scalars and
other custom types consistently before submission. Nonfinite float values can
reach row checks; `Unique` rejects them. `1`, `1.0`, True and `"1"` remain distinct.

## Uniqueness and affected records

`Unique("reference")` or `Unique(["tenant", "reference"])` checks active records
within a single **source, dataset, consumer name and contract version**. It does
not merge records from different sources. Another consumer can have different
uniqueness requirements on the same input.

Fields must contain strings, integers, booleans or finite floats. Containers fail.
Missing fields always fail. Nulls fail unless `ignore_nulls=True`, in which case
any null component excludes that record from the uniqueness index. No string,
numeric, timezone or case coercion is performed. Float negative zero equals zero.

When two records share a value, both receive open incidents. An update/delete
rechecks the previous and new groups and resolves incidents for every record that
is now unique. Other row failures remain open. Groups of three stay invalid until
only one record remains. Warning-severity uniqueness incidents do not count as
failed records.

Indexes target affected groups; the engine does not rescan all records for each
event. Group counts are cached during one event, but a large duplicate group still
requires touching its members. The active-record count is maintained by deltas.
This version exposes counts, not generic sum/mean/sketch aggregation rules.

## Current quality versus historical evaluations

`quality.incidents()` returns open stateful incidents across the store. Filter by
`contract`, `source`, `version`, and `status="open" | "resolved" | "all"`. Results
are limited to the latest 100 by default; pass a larger `limit` when needed.
Each incident includes a record-key hash, rule details, opening and latest event,
and resolution event/time. A persistent failure keeps its incident ID. A correction
closes it; a later recurrence creates a new incident. Diagnostic changes for the
same rule close the prior incident and open a new one.

`quality.stats(contract="billing", source="orders-feed")` reports active `records`,
`open_incidents`, and distinct `failed_records` for that engine's registered
contract version. Active-record counts are incremental; incident counts are
queried from current open incidents. Zero counts mean only that no relevant state
is known or active, never that a delivery is complete or ready.

`store.results()` and `store.incidents()` remain immutable observation history.
They are not the stateful current-state view. When a newly arriving duplicate
invalidates an older record, that older record's historical result remains as
originally evaluated; its current incident is opened in the stateful lifecycle.
The return value of `process()` describes only the submitted record per consumer.

## Atomicity and monitor integration

State changes, uniqueness indexes, incremental counts, event fingerprints,
historical results and incident transitions commit in one SQLite transaction
across all matching consumers. A later consumer error rolls back earlier consumer
changes. `Monitor` includes its checkpoint in that same transaction.

Use `StatefulDataQual` with the same SQLiteStore passed to Monitor. A custom
`PollingSource` must yield `Delivery(DataEvent(..., sequence=...), next_position)`.
The built-in v0.2 SQL/file polling sources **do not supply record revisions** and
cannot be plugged directly into the stateful engine without a source-specific
adapter. The library deliberately does not infer ordering from a file's row number
or SQL key. SQL polling still does not capture updates/deletes; CDC adapters remain
future work. The new engine processes changes supplied by an application/adapter.

The first missing revision, conflicting event or storage failure stops monitoring
without advancing that delivery's checkpoint. Old committed deliveries remain.
Stale events and replays are safe to acknowledge. Rule errors still create blocking
incidents and commit as validation failures. No automatic repair or retry is added.

SQLite serializes state writers with `BEGIN IMMEDIATE`. Stale checkpoint revisions
are rejected. This is local transactional consistency, not a distributed worker
lease or cross-database transaction. Custom rules must be deterministic and free
of side effects; nested DataQual/store writes are rejected. `evaluate()` is not
available on the stateful engine because its evaluation and mutation must be atomic.

## Upgrading, storage and limitations

Stateful initialization adds separate tables to existing SQLite stores. Old
results, incidents and checkpoints are retained. Back up valuable stores before
upgrades. Starting stateful tracking for a contract version that already has
stateless history is rejected: use a new contract version/name and replay a
complete retained source history or a consistent snapshot with explicit revisions.
Old stateless results are not silently converted to current record state.

Contract versions isolate state. Increment the version whenever rule semantics,
keys or uniqueness definitions change; replay retained data to bootstrap the new
version. Shape changes are detected, but arbitrary predicate code or changed range
bounds cannot be inferred automatically. Use a new monitoring stream ID as well.
Old versions keep their historical/open incidents; filter `version` deliberately.

Full source records and raw key/unique values are not stored. The database contains
typed hashes, ordering/tombstone state, payload fingerprints, diagnostics and event
IDs. Hashes are not encryption or anonymization: low-entropy values can be guessed.
Custom diagnostic messages and event IDs are stored as supplied and may contain
private data. Protect the SQLite file accordingly.

Event history, tombstones and resolved incidents grow over time. Automatic
retention/compaction is not implemented; deleting tombstones or replay history can
break ordering and idempotency. Only SQLite storage is supported for stateful
processing. CDC, statistical drift, and automated source correction remain later
milestones. Version 0.4 adds a separate
[readiness engine](READINESS.md) with explicit partition and completion semantics;
StatefulDataQual alone still does not produce readiness verdicts.
