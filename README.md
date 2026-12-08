# DataQual

**Consumer-aware data quality, independent of where your data comes from.**

DataQual lets each downstream consumer define its own requirements, evaluates
incoming records against matching contracts, and records actionable incidents.
The same record can pass a voltage-analysis contract and fail a thermal-analysis
contract. Python applications, files, and SQL tables use the same validation engine.

**Version 0.1.0 — alpha.** This first release provides record validation and
explicit snapshots. Continuous change capture, incident resolution, and partition
readiness are planned separately; a passing record is not a ready partition.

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

## Rules and contracts

| Rule | Behavior |
| --- | --- |
| `NotNull("field")` | Distinguishes absent fields from null values; rejects `None` and numeric NaN; accepts empty strings |
| `Range("field", minimum=0, maximum=100)` | Inclusive finite numeric bounds; rejects booleans and numeric strings |
| `Between(...)` | Alias for `Range` |
| `Predicate("rule_id", callable, message="...")` | Custom record or cross-column check returning a Python `bool` |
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

`insert`, `snapshot`, and `update` events validate their `after` record. Updates
do not resolve previous incidents in v0.1. Delete events return `skipped`, never
`passed`. Empty inputs produce no results and imply no completeness guarantee.

## Persistence and failure behavior

`SQLiteStore` atomically records each result and its incidents. Replay of
`(source, dataset, event_id, contract, contract_version)` does not duplicate stored
results or incidents. The original stored evaluation is retained; validation
still executes on replay. Event IDs must uniquely identify immutable observations.
Changed data requires a new event ID; changed rules require a new contract version.

No source records or event metadata are stored. Incidents retain event ID, source,
dataset, contract/version, field, rule, severity, message, and detection time so
you can correlate them with upstream logs. Store files are local SQLite databases;
protect them according to your data policy. Use one store instance per thread and
close it or use a context manager. Storage and connector errors propagate rather
than being reported as success. Persistence is atomic per consumer result, not
across all consumers of an event; replay safely completes partial processing.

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
python -m build
python -m twine check dist/*
```

See [the roadmap](docs/ROADMAP.md), [architecture](docs/ARCHITECTURE.md),
[release process](docs/RELEASING.md), and [changelog](CHANGELOG.md).

MIT licensed.
