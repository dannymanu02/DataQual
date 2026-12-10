# DataQual

**Consumer-aware data quality, independent of where your data comes from.**

DataQual lets each downstream consumer define its own requirements, evaluates
incoming records against matching contracts, and records actionable incidents.
The same record can pass a voltage-analysis contract and fail a thermal-analysis
contract. Python applications, files, and SQL tables use the same validation engine.

**Version 0.4.0 — alpha.** Validate records, monitor completed files/SQL inserts,
track corrections and uniqueness, and gate pipelines on explicit partition
readiness. Readiness combines quality, minimum rows, completion signals and
pending changes. CDC remains future work; a passing record alone is not readiness.

## Install from this repository

Python 3.11 or newer:

```bash
git clone https://github.com/dannymanu02/DataQual.git
cd DataQual
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
# Optional SQL connector:
python -m pip install -e '.[sql]'
```

The project is named **DataQual**, its Python import is `dataqual`, and its
distribution name is **`dataqual-engine`**. The unrelated distribution `dataqual`
already exists on PyPI. This project has **not yet been published to PyPI**; use
the repository install above. Do not install both distributions in the same
environment because their import namespaces may overlap.

## Two consumers, one record

```python
from dataqual import Contract, DataEvent, DataQual, SQLiteStore
from dataqual.rules import NotNull, Range

with SQLiteStore("quality.sqlite") as store:
    quality = DataQual(store=store)
    quality.register(
        Contract(
            name="voltage_analysis",
            dataset="cell_measurements",
            rules=(NotNull("cell_id"), Range("voltage", minimum=2.5, maximum=4.2)),
        )
    )
    quality.register(
        Contract(
            name="thermal_analysis",
            dataset="cell_measurements",
            rules=(NotNull("cell_id"), NotNull("temperature")),
        )
    )

    event = DataEvent(
        event_id="ingestion-batch-42:row-1",
        source="lab_ingestion",
        dataset="cell_measurements",
        after={"cell_id": 1002, "voltage": 3.8, "temperature": None},
    )
    for result in quality.process(event):
        print(result.contract, result.status)
    # voltage_analysis passed
    # thermal_analysis failed

    print(store.incidents(contract="thermal_analysis"))
```

Voltage bounds are illustrative and belong in the consumer's contract.

## Inputs

```python
from dataqual.sources import MemorySource, FileSource

# run() is lazy: iterate it to perform validation. It does not retain all results.
for result in quality.run(MemorySource(records, dataset="orders")):
    print(result.to_dict())

source = FileSource(
    "orders.csv",
    dataset="orders",
    converters={"id": int, "amount": float},
)
# Also supports .json arrays, .jsonl and .ndjson object streams.
```

These snippets assume a `DataQual` instance with matching contracts and an open
store, if configured. `MemorySource` accepts an iterable of dictionaries. For
upstream events that already have stable IDs, pass `DataEvent` objects directly to
`process()` or `run()` so retries preserve those IDs.

CSV cells remain strings unless a converter is provided; blank cells become
`None`. Invalid structure or conversion raises an exception. Read files only
after their producer finishes writing them. JSON arrays load into memory; CSV
and JSONL stream. Each connector read generates new event IDs, so a fresh scan
is a fresh observation, not a deduplicated retry.

```python
from sqlalchemy import create_engine
from dataqual.sources import SQLSource

database = create_engine("sqlite:///application.sqlite")
try:
    for result in quality.run(SQLSource(database, table="orders", dataset="orders")):
        print(result.to_dict())
finally:
    database.dispose()
```

SQLSource reads a table snapshot through SQLAlchemy. SQLite is integration-tested;
other SQLAlchemy dialects require their own drivers and are not yet certified.
The caller controls database credentials and isolation. Consistency, server-side
streaming, and transaction impact depend on the database/driver. This is **not**
CDC, incremental polling, or a background watcher.

## Continuous monitoring

```python
from dataqual import Contract, DataQual, Monitor, SQLiteStore
from dataqual.rules import NotNull, Range
from dataqual.sources import DirectorySource

quality = DataQual()
quality.register(
    Contract(
        "billing",
        "orders",
        (NotNull("id"), Range("amount", minimum=0)),
    )
)
with SQLiteStore("quality.sqlite") as store:
    monitor = Monitor(
        quality,
        DirectorySource("./incoming", dataset="orders"),
        store=store,
        stream_id="orders-files-v1",
    )
    monitor.watch(poll_interval=5, on_poll=print)  # Ctrl+C stops and closes the source.
```

Create `./incoming` first. After writing and closing `batch.jsonl`, its producer
publishes `batch.jsonl.done`. DataQual then reads the completed, immutable file.
Restart with the same store and stream ID to resume. Use `poll_once()` for a single
poll, or pass a `threading.Event` as `stop` for cooperative shutdown. Validation
failures are recorded and acknowledged; source/storage errors stop the monitor.

For append-only SQL, use `SQLPollingSource(engine, table="orders",
cursor_column="id", source="billing-db", assume_commit_ordered=True)`. This requires
a single integer primary key and a producer that guarantees increasing keys in
**commit order**. An auto-increment key alone does not meet that requirement.
Updates, deletes, and late lower keys are not captured. Use CDC for those workloads.

See [monitoring guarantees and recovery](docs/MONITORING.md) and runnable
[file](examples/continuous_files.py) / [SQL](examples/continuous_sql.py) demos.

## Stateful corrections and uniqueness

```python
from dataqual import Contract, DataEvent, SQLiteStore, StatefulDataQual
from dataqual.rules import Range, Unique

with SQLiteStore("quality.sqlite") as store:
    quality = StatefulDataQual(store=store)
    quality.register(
        Contract(
            "billing_state",
            "orders",
            (Range("amount", minimum=0), Unique("reference")),
            key=("id",),
        )
    )
    quality.process(
        DataEvent(
            "orders-feed",
            "orders",
            {"id": 1, "amount": -5, "reference": "A"},
            event_id="change-1",
            sequence=1,
        )
    )
    quality.process(
        DataEvent(
            "orders-feed",
            "orders",
            {"id": 1, "amount": 10, "reference": "A"},
            event_id="change-2",
            sequence=2,
            operation="update",
        )
    )
    assert quality.incidents(contract="billing_state") == []
    print(quality.incidents(contract="billing_state", status="resolved"))
```

Use stable record keys and explicit increasing per-record sequences. Updates
require complete after-images; deletes retain ordering tombstones. Duplicate
incidents cover every conflicting record and resolve when the conflict disappears.
Replays do not change counters; older events cannot undo newer changes. Current
state is isolated per source/dataset/consumer/version. See [stateful semantics and
storage limits](docs/STATEFUL.md) before integrating a source.

Built-in snapshot and polling connectors do not emit record revisions. Stateful
processing requires application-supplied events or a custom adapter that provides
those revisions; this release does not add database CDC.

## Pipeline readiness

```python
from dataqual import Contract, DeliveryPolicy, ReadinessDataQual, SQLiteStore
from dataqual.rules import NotNull

with SQLiteStore("quality.sqlite") as store:
    quality = ReadinessDataQual(store=store)
    quality.register(
        Contract(
            "daily_orders",
            "orders",
            (NotNull("customer_id"),),
            key=("id",),
            partition_by="business_date",
            delivery=DeliveryPolicy(min_rows=100),
        )
    )
    scope = dict(contract="daily_orders", source="orders-feed", partition="2026-12-10")
    # Process sequenced events, then receive the producer's completion barrier.
    observed = quality.readiness(**scope)
    quality.mark_complete(**scope, expected_revision=observed.revision)
    ticket = quality.require_ready(**scope)  # Raises while missing, invalid or stale.
```

This example deliberately blocks until its records arrive. Announce queued changes
with `quality.announce(event)` before buffering them. New changes invalidate
completion; corrections require a fresh completion signal. Reports give `pending`,
`blocked`, `ready`, or `stale` plus concrete reasons. DeliveryPolicy also supports
time-zone-aware deadlines. The gate checks known state; pair it with a stable
source snapshot for the actual pipeline read. See [readiness guarantees](docs/READINESS.md)
and [the runnable demo](examples/pipeline_readiness.py).

## Rules and contracts

| Rule | Behavior |
| --- | --- |
| `NotNull("field")` | Distinguishes absent fields from null values; rejects `None` and numeric NaN; accepts empty strings |
| `Range("field", minimum=0, maximum=100)` | Inclusive finite numeric bounds; rejects booleans and numeric strings |
| `Between(...)` | Alias for `Range` |
| `Predicate("rule_id", callable, message="...")` | Custom record or cross-column check returning a Python `bool` |
| `Unique("field")` / `Unique(["a", "b"])` | Stateful-only uniqueness across active records; no type coercion |
| Subclass `Rule` | Implement `validate(record) -> Violation \| None` |

Rules support `severity="warning"`; warnings produce incidents but do not fail
the record. Unexpected rule exceptions always fail validation, including errors
in warning rules. Exception text is omitted from diagnostics because it can
contain source data. Built-in diagnostics contain field names and expectations,
not raw values. Custom rule messages are stored as supplied; keep sensitive data
out of them. Each rule receives a deep copy of the record to isolate mutations.

Contracts match `dataset` and optionally `source`. Contract names and each
contract's rule IDs must be unique. Set `version="2"` when changing a contract;
do not mutate rules after registration. Unmatched events yield no results.

With the original `DataQual` engine, `insert`, `snapshot`, and `update` validate
the after-record without resolving previous incidents; deletes are skipped.
`StatefulDataQual` additionally updates record state and incident lifecycle.
Empty inputs produce no results and imply no completeness guarantee.

## Persistence and failure behavior

`SQLiteStore` atomically records each result and its incidents. Replay of
`(source, dataset, event_id, contract, contract_version)` does not duplicate stored
results or incidents. The original stored evaluation is retained; validation
still executes on replay. Event IDs must uniquely identify immutable observations.
Changed data requires a new event ID; changed rules require a new contract version.

No source records or arbitrary event metadata are stored. Incidents retain event ID, source,
dataset, contract/version, field, rule, severity, message, and detection time so
you can correlate them with upstream logs. Store files are local SQLite databases;
protect them according to your data policy. Use one store instance per thread and
close it or use a context manager. Storage and connector errors propagate rather
than being reported as success. Direct `process()` persistence is atomic per
consumer result; replay safely completes partial processing. `Monitor` commits
all consumers of a delivery and its checkpoint in one transaction. Stream state
also stores source configuration, consumer versions, offsets, and file names/hashes;
it never stores database connection URLs. See the monitoring guide for identity
and replay rules.

When stopping `run()` early, call the returned generator's `close()` (or use
`contextlib.closing`) to release the current source connection promptly.

## Develop and verify

```bash
python -m pip install -e '.[dev]'
ruff check .
ruff format --check .
pytest --cov=dataqual --cov-report=term-missing
python examples/consumer_contracts.py
python examples/sql_snapshot.py
python examples/continuous_files.py
python examples/continuous_sql.py
python examples/stateful_corrections.py
python examples/pipeline_readiness.py
python -m build
python -m twine check dist/*
```

See [the roadmap](docs/ROADMAP.md), [architecture](docs/ARCHITECTURE.md),
[release process](docs/RELEASING.md), and [changelog](CHANGELOG.md).

MIT licensed.
