# Monitoring, checkpoints and recovery

Version 0.2 introduces `Monitor` and `PollingSource`. Existing v0.1 snapshot and
direct-validation APIs continue to work. Opening a v0.1 SQLite store adds a
`streams` table without changing existing results or incidents. Back up important
state files before upgrades.

Version 0.3 also accepts `StatefulDataQual` with the same SQLiteStore. In that mode
the transaction includes current record state, duplicate-group incident changes,
and the checkpoint. Sources must supply explicit per-record sequences; the built-in
v0.2 polling sources do not. See [stateful source requirements](STATEFUL.md).

## What is acknowledged

A source yields `Delivery(event, position)`. Position is a JSON object describing
where to resume **after** that delivery. The monitor evaluates every matching
contract, then commits their results, incidents, and the next position in one
SQLite transaction. A `None` event records progress without a validation result,
such as the end of an empty file.

- Crash before commit: the delivery is replayed, with the same event ID.
- Crash during commit: SQLite recovery retains the previous checkpoint or the
  fully committed delivery, never a partial group of consumers.
- Crash after commit: the next process resumes after the committed delivery.
- Invalid record or rule exception: failed results/incidents are persisted and
  acknowledged, allowing later records to be processed.
- Parser, connection, or storage failure: the exception propagates and the
  current delivery is not acknowledged. Earlier committed deliveries remain.
- No matching consumer: the monitor refuses to start. It cannot silently consume
  an entire stream with no contracts.

Validation execution is at-least-once under the source assumptions below. Stored
results are deduplicated by observation and contract version. This is not a claim
of exactly-once execution, external side effects, or upstream message acknowledgment.
Custom predicates should be deterministic and free of external side effects.

`DataQual.evaluate(event)` performs pure evaluation without calling its store.
Monitoring delegates to the engine's `process_delivery()`; the original engine
evaluates then commits through its `CheckpointStore`, while the stateful engine
evaluates and mutates inside one transaction.
If `DataQual.store` is configured it must be the same instance as the monitor's.

## Identity and configuration

Use a stable, unique `stream_id` for each source/consumer group. The store binds it
to source configuration, source/dataset names, and consumer names, versions, rule
IDs and severities. A mismatch raises `StreamConfigurationError`, even on restart.
Add/change consumers using a new stream ID to explicitly replay retained history;
do not silently resume them from another consumer's current position.

Always bump `Contract.version` when rule meaning changes, including range bounds
or predicate code. Do not mutate contracts/rules while monitoring. The manifest
cannot inspect arbitrary Python semantics. Replaying identical events under the
same contract version retains the original stored evaluation.

Use one worker per stream. Each acknowledgment compares the previously read
checkpoint revision; a stale worker raises `CheckpointConflict` and rolls back its
results. This is conflict detection, not distributed scheduling or a worker lease.
Each thread must own its SQLiteStore instance. Keep SQLite on a supported local
filesystem; no network-filesystem durability guarantee is added by this library.

## Completed-file source

`DirectorySource` reads `.csv`, `.json`, `.jsonl`, and `.ndjson` files in one
directory (nonrecursive). A file is eligible only after `<filename>.done` exists.
Producers must close/flush the data file before publishing the marker, and keep
the contents and name immutable after publication. A marker is an explicit
producer contract, not an inferred file-size stability heuristic.

The checkpoint records each file's name, SHA-256, last committed row and completion
state. Event IDs include directory, parser configuration/version, file name, content
hash and row number. Filename ordering never acts as a high-water mark: a newly
published `a.json` is discovered even after `z.json` has completed. Identical data
under a different filename is a different observation.

Changing a published file raises `SourceChangedError` when detected, including on
restart. Keep partially processed files and markers in place. Fully processed
files can be archived, but never reuse their names for different contents. File
mutation during reading violates the producer contract; already committed rows
are not rolled back as a group. The next hash check detects the changed content.

`max_records_per_poll` (default 1,000) bounds the number of records emitted per
poll. Resuming a partial file reparses earlier rows without revalidating them.
Files are hashed in full each poll and after completing a read. JSON arrays load
in memory; CSV/JSONL stream. Discovery and hashes are not bounded by this record
limit. The checkpoint's per-file ledger grows with published files. This initial
adapter targets modest directories, not large object stores; automatic retention
and compacting the ledger are not implemented.

CSV converters apply only to CSV files; blank cells become None. Increment
`parser_version` after changing converter semantics and start a new stream.
Parser version changes generate new event identities. The same record identity
must never mean two different parsed records.

For malformed data, monitoring stops at the last committed row. Restore the
original immutable source if it was corrupted. For intentionally changed contents
or parsing, use a new stream (and parser version as appropriate), retaining the
old store for audit. There is no automatic skip, retry loop, quarantine or repair.

## Append-only SQL source

`SQLPollingSource` reads one ordered batch per poll through a caller-owned
SQLAlchemy engine. It verifies that `cursor_column` is the table's single integer
primary key. Each query requests keys greater than the committed cursor, ordered
ascending, limited by `batch_size` (default 1,000). The initial scan includes all
rows, including negative and zero keys. Each row is acknowledged independently.

Set `assume_commit_ordered=True` only when the producer guarantees:

1. Rows are immutable and never deleted/replaced.
2. Newly visible commits have keys strictly greater than all previously visible
   keys. Serialized publication with a single writer is one possible design.
3. `source` uniquely identifies the logical database. Do not repoint that name to
   another database while retaining its stream checkpoint. Start a new stream and
   use a new source identity after a database replacement/reset.

Auto-increment/sequence allocation is not commit ordering: transaction A can
reserve key 10, transaction B commit key 11, and A commit later. Once 11 is
checkpointed, 10 is missed. This connector cannot detect or repair that violation.
Updates, deletes, late lower keys, and reused keys are outside its guarantee.
Use a CDC adapter when these conditions cannot be enforced. Timestamp cursors are
intentionally unsupported. Only SQLite is integration-tested so far; other
SQLAlchemy dialects require separate driver/operational validation.

SQL event IDs include table/schema/cursor identity and key; source/dataset form
part of the stored deduplication key. Connection URLs and credentials are omitted
from checkpoint manifests. The caller owns the engine and configures database
timeouts; DataQual closes connections after each poll and never disposes the
caller-owned engine.

## Shutdown and supervision

`watch()` blocks in the calling thread. It opens the source once, polls, and uses
an interruptible wait between polls. A `threading.Event` passed as `stop` is checked
between deliveries; any already fetched delivery finishes its commit. Idle waits
stop promptly. In-flight SQL, file hashing, parsing and rule execution use their
own timeouts and cannot be forcibly cancelled by the stop event.

Ctrl+C propagates `KeyboardInterrupt` after cleanup. Source iterators and source
resources close on success, error and interruption. `on_poll(summary)` runs after
commits; a callback failure stops monitoring without undoing committed work.
`max_polls` allows bounded runs; `poll_once()` opens and closes automatically unless
used inside `with monitor:`. Callers own store lifetime.

Run under your existing process supervisor if automatic restart/backoff is
required. A completed poll says nothing about partition completeness, delivery
deadlines or readiness; those remain later-version features.

## Connector extension

Subclass `PollingSource` and implement `configuration()`, `poll(position)`, and
optional `open()`/`close()`. Return a finite sequence of deliveries per poll. Use
stable event IDs on replay, fresh JSON position objects, and a credential-free
configuration that changes when source semantics change. Do not advance a source's
external offset before the monitor commits. External broker acknowledgments and
transaction-log CDC are not part of this version's connector protocol.
