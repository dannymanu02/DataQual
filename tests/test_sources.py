import json

import pytest
from sqlalchemy import Column, Float, Integer, MetaData, Table, create_engine

from dataqual import Contract, DataQual
from dataqual.rules import NotNull, Range
from dataqual.sources import FileSource, MemorySource, SQLSource


def engine():
    quality = DataQual()
    quality.register(Contract("billing", "orders", [NotNull("id"), Range("amount", minimum=0)]))
    return quality


@pytest.mark.parametrize("suffix", [".csv", ".json", ".jsonl", ".ndjson"])
def test_file_formats_share_engine(tmp_path, suffix):
    path = tmp_path / f"orders{suffix}"
    records = [{"id": 1, "amount": 10}, {"id": 2, "amount": -5}]
    if suffix == ".csv":
        path.write_text("id,amount\n1,10\n2,-5\n")
    elif suffix == ".json":
        path.write_text(json.dumps(records))
    else:
        path.write_text("\n".join(json.dumps(row) for row in records))
    converters = {"id": int, "amount": float} if suffix == ".csv" else None
    results = list(engine().run(FileSource(path, dataset="orders", converters=converters)))
    assert [r.passed for r in results] == [True, False]
    assert all(r.source == "files" for r in results)


def test_csv_blank_cells_are_null_and_types_explicit(tmp_path):
    path = tmp_path / "orders.csv"
    path.write_text("id,amount\n1,\n2,5\n")
    events = list(FileSource(path, dataset="orders"))
    assert events[0].after == {"id": "1", "amount": None}
    assert events[1].after == {"id": "2", "amount": "5"}
    assert not list(engine().run(events))[1].passed


@pytest.mark.parametrize(
    "text", ["id,id\n1,2", "id,amount\n1,2,3", "id,amount\n1", ",amount\n1,2", ""]
)
def test_malformed_csv_rejected(tmp_path, text):
    path = tmp_path / "bad.csv"
    path.write_text(text)
    with pytest.raises(ValueError):
        list(FileSource(path, dataset="orders"))


@pytest.mark.parametrize("text", ['{"id": 1}', "[1]", "[null]", "bad json"])
def test_malformed_json_rejected(tmp_path, text):
    path = tmp_path / "bad.json"
    path.write_text(text)
    with pytest.raises(ValueError):
        list(FileSource(path, dataset="orders"))


def test_empty_json_is_empty_source_not_passing_partition(tmp_path):
    path = tmp_path / "empty.json"
    path.write_text("[]")
    assert list(engine().run(FileSource(path, dataset="orders"))) == []


def test_conversion_error_not_swallowed(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("amount\nnot-a-number\n")
    with pytest.raises(ValueError):
        list(FileSource(path, dataset="orders", converters={"amount": float}))


def test_unknown_csv_converter_rejected(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("amount\n1\n")
    with pytest.raises(ValueError):
        list(FileSource(path, dataset="orders", converters={"missing": int}))


def test_memory_source_is_lazy():
    observed = []

    def records():
        observed.append(1)
        yield {"id": 1, "amount": 3}

    results = engine().run(MemorySource(records(), dataset="orders"))
    assert observed == []
    assert next(results).passed
    assert observed == [1]
    results.close()


def test_sql_snapshot_matches_memory_and_quotes_identifiers():
    database = create_engine("sqlite://")
    metadata = MetaData()
    table = Table(
        'order " records',
        metadata,
        Column("id", Integer, primary_key=True),
        Column("amount", Float),
    )
    metadata.create_all(database)
    records = [{"id": 1, "amount": 3}, {"id": 2, "amount": -1}]
    with database.begin() as connection:
        connection.execute(table.insert(), records)
    try:
        sql = list(
            engine().run(SQLSource(database, table=table.name, dataset="orders", batch_size=1))
        )
        memory = list(engine().run(MemorySource(records, dataset="orders")))
        assert sorted(r.status for r in sql) == sorted(r.status for r in memory)
        assert sum(r.passed for r in sql) == 1
        assert database.pool.checkedout() == 0 if hasattr(database.pool, "checkedout") else True
    finally:
        database.dispose()


def test_source_configuration_rejected(tmp_path):
    with pytest.raises(ValueError):
        FileSource(tmp_path / "orders.parquet", dataset="orders")
    with pytest.raises(ValueError):
        FileSource(tmp_path / "orders.json", dataset="orders", converters={"id": int})
    with pytest.raises(ValueError):
        SQLSource(None, table="orders", batch_size=0)
