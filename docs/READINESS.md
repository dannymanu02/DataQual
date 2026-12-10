# Partition readiness and pipeline gates

Version 0.4 adds `ReadinessDataQual`, built on the stateful engine. A readiness
contract needs a stable key, `partition_by`, and a `DeliveryPolicy`. Events still
require explicit per-record sequence numbers. Existing DataQual and StatefulDataQual
APIs remain unchanged; their passing results are not partition readiness verdicts.

```python
from dataqual import Contract, DeliveryPolicy, ReadinessDataQual, SQLiteStore
from dataqual.rules import NotNull, Range

store = SQLiteStore("quality.sqlite")
quality = ReadinessDataQual(store=store)
quality.register(
    Contract(
        "daily_billing",
        "orders",
        (NotNull("customer_id"), Range("amount", minimum=0)),
        key=("id",),
        partition_by="business_date",
        delivery=DeliveryPolicy(
            min_rows=100,
            expected_by="05:00",
            timezone="America/New_York",
            day_offset=1,
        ),
    )
)
```

`day_offset=1` means a business-date partition is expected at 05:00 the next local
day. Without a deadline, partition labels may be any nonempty string. With one,
labels must be exact `YYYY-MM-DD` dates. Full records are not retained, but
partition labels and pending event identities are persisted. Close the store
when finished, or use a context manager.

## State and reasons

Call `quality.readiness(contract=..., source=..., partition=...)` for a report.
The report contains its state, reasons, active-record and failed-record counts,
pending-event count, current/completed revisions, UTC deadline and evaluation time.

| State | Meaning |
| --- | --- |
| `pending` | The partition has never been completed; more records, validation, or a completion signal are needed |
| `blocked` | Blocking quality incidents exist, a completed delivery is below its row minimum, or the deadline has arrived while requirements remain unmet |
| `ready` | Current revision is explicitly completed, no announced changes remain, minimum row count is met, and no active record has a blocking incident |
| `stale` | A previously completed partition changed and needs a fresh completion signal; no higher-priority blocking condition currently applies |

Reasons can include `quality_failures`, `changes_pending`, `completion_required`,
`insufficient_rows`, and `deadline_missed`. Unknown partitions fail closed. Empty
partitions can become ready only with `min_rows=0` and explicit completion.
Warnings do not block readiness. Minimum row count alone never proves completeness.

Reports are computed transactionally from persisted state, so deadlines can change
the verdict without new records or a running background worker. The deadline is a
current overdue check, not a historical SLA log. A corrected, completed delivery
can become ready after the deadline; ready data does not expire just because time
has passed. Reports do not claim all expected source records were observed.

## Completion is a producer assertion

After an adapter has processed every change up to a producer's completion barrier:

```python
scope = dict(contract="daily_billing", source="orders-feed", partition="2026-12-10")
observed = quality.readiness(**scope)
completed = quality.mark_complete(**scope, expected_revision=observed.revision)
```

The supplied revision is compared inside the transaction. A concurrent change
raises `ReadinessConflictError`; pending work raises `NotReadyError`. Calling
`mark_complete()` can produce a blocked report when data quality or the row count
fails. Completion is not a manual override of validation.

Every applied change invalidates the previous completion signal, including a
valid correction. The adapter must provide a fresh signal for the new revision.
Replaying the same event or processing an unannounced older sequence does not
invalidate readiness. Revision numbers are opaque increasing counters, not source
offsets or event counts; one event can affect a partition more than once.

Completion is scoped to source/dataset/consumer/version/partition. It is not
inferred from an idle poll, a directory `.done` marker, wall-clock time, or observing
enough rows. The caller is responsible for the truth of its completion assertion.

## Pending work and buffering

If a change can wait in a queue before validation, announce it durably first:

```python
quality.announce(event)
# Then buffer/queue or submit the exact same event:
quality.process(event)
```

An announcement immediately invalidates affected completion signals. Pending work
clears only when the exact event is processed, in the same transaction as state,
incident and checkpoint changes. Announcements are idempotent; mismatched payloads
raise `EventConflictError`. A processing/storage failure retains the pending work.
Retry the original event after recovery. There is no unsafe "force ready" or
automatic expiry for pending events.

Announce well-formed envelopes with valid keys, partitions and sequences. If an
envelope cannot identify its partition, it is rejected; an adapter must stop its
delivery and withhold completion rather than ignoring that error. Direct synchronous
`process()` does not need a separate announcement, but cannot account for external
changes it has not been told about.

For contracts with `Unique`, uniqueness spans the whole source/dataset, including
other partitions. Any pending change conservatively prevents readiness across
that consumer namespace and invalidates known completed partitions. This avoids
claiming another partition is safe before the queued value is examined. After
processing, changed duplicate incidents invalidate every affected partition.
Contracts without cross-partition uniqueness keep pending work partition-local.

## Updates, moves and deletes

Updates require the partition field in the complete after-image. Moving a record
between partitions updates membership and invalidates both. A known record's
delete can omit the partition field because the engine retains its membership.
If supplied, it must match the tracked partition. Deleting an unknown key requires
the partition in `before`. Membership tombstones remain for ordering/recovery.

Uniqueness stays dataset-wide per consumer version, rather than silently changing
to partition-scoped checks. Removing a duplicate in partition B can resolve an
incident in A; A's old completion signal is invalidated by that quality change.

## Pipeline gate and stable reads

At the start of the pipeline:

```python
ticket = quality.require_ready(**scope)
# Extract/process the immutable source snapshot or version associated with this delivery.
# Before committing outputs, an optional second check detects known intervening changes:
quality.require_ready(**scope, expected_revision=ticket.revision)
```

`require_ready()` returns a report only for ready data. Otherwise `NotReadyError`
contains the report; an expected-revision mismatch raises `ReadinessConflictError`.
Unknown contracts or invalid settings also raise. Callers must not catch these
exceptions and then run the guarded workload anyway.

The gate is a transactional check of **DataQual's known state**, not a lock on the
source database, a frozen dataset, or a distributed transaction. Source data can
change immediately after the check. Use immutable delivery artifacts, a versioned
snapshot, or a suitable source transaction to bind processing to the validated
input. A second revision check detects known changes but does not close that
external race. Queue announcements and completion barriers must be ordered by the
adapter; this release does not infer CDC lag from the source itself.

## Time zones and DST

`expected_by` uses strict 24-hour `HH:MM`. Deadlines use IANA time zones and are
compared as UTC instants. An injected `now=` must be timezone-aware; naive clocks
are rejected. UTC requires no timezone database. Other zones use system tzdata;
install Python's `tzdata` package if your platform does not provide it.

A deadline in a nonexistent spring-forward time raises instead of guessing.
A repeated fall-back time requires `DeliveryPolicy(fold=0)` for the first occurrence
or `fold=1` for the second. With no fold configured, ambiguous times raise. Choose
a different unambiguous deadline or an explicit fold before processing that
partition; invalid time settings can never produce a ready report.

## Persistence and upgrading

Initialization adds readiness tables; existing history, state and checkpoints are
retained. Back up valuable stores before upgrading. Converting an existing stateful
contract requires a new version and replay/bootstrap with partition labels; old
records cannot be silently assigned to partitions. Policy or partition-field
changes are detected for the same version. Increment the contract version and use
a new monitoring stream when changing those semantics.

Monitor uses the same transaction for record state, partition invalidation, pending
acknowledgment and source checkpoint. No completion is inferred from a successful
poll. Built-in SQL/file polling still lacks per-record revisions and CDC; readiness
uses explicitly sequenced application/custom-adapter events. Reports and current
counts describe only the retained state DataQual has observed.

See [the runnable pipeline example](../examples/pipeline_readiness.py) and the
[stateful contract requirements](STATEFUL.md). Retention/compaction, automated
source repair, CDC and orchestration integrations remain later work.
