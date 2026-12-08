from pathlib import Path

import pytest
from sqlalchemy import Column, Float, Integer, MetaData, String, Table, create_engine

from dataqual import Contract, DataQual, Monitor, SQLiteStore
from dataqual.checkpoints import StreamConfigurationError
from dataqual.rules import NotNull, Range
from dataqual.sources import DirectorySource, SourceChangedError, SQLPollingSource


def quality():
    engine = DataQual()
    engine.register(Contract("billing", "orders", [NotNull("id"), Range("amount", minimum=0)]))
    return engine


def worker(source, store):
    return Monitor(quality(), source, store=store, stream_id="orders")


def publish(directory, name, content, *, complete=True):
    path = directory / name
    path.write_text(content)
    if complete:
        Path(str(path) + ".done").touch()
    return path


def test_only_marked_files_are_consumed_and_late_names_are_discovered(tmp_path):
    publish(tmp_path, "z.json", '[{"id": 1, "amount": 10}]')
    pending = publish(tmp_path, "b.json", '[{"id": 2, "amount": -1}]', complete=False)
    with SQLiteStore() as store:
        source = DirectorySource(tmp_path, dataset="orders")
        assert worker(source, store).poll_once().records == 1
        assert worker(source, store).poll_once().records == 0
        Path(str(pending) + ".done").touch()
        publish(tmp_path, "a.json", '[{"id": 3, "amount": 2}]')
        summary = worker(source, store).poll_once()
        assert (summary.records, summary.failed) == (2, 1)
        assert len(store.results()) == 3


def test_file_resume_across_store_reopen_and_no_duplicate_incidents(tmp_path):
    publish(tmp_path, "orders.jsonl", "\n".join(f'{{"id": {n}, "amount": -1}}' for n in range(4)))
    state = tmp_path / "state.sqlite"

    def source():
        return DirectorySource(tmp_path, dataset="orders", max_records_per_poll=2)

    with SQLiteStore(state) as store:
        assert worker(source(), store).poll_once().records == 2
        assert store.checkpoint("orders").position["files"]["orders.jsonl"]["row"] == 2
    with SQLiteStore(state) as store:
        assert worker(source(), store).poll_once().records == 2
        assert worker(source(), store).poll_once().records == 0
        assert store.checkpoint("orders").position["files"]["orders.jsonl"]["complete"]
        assert len(store.incidents()) == 4


def test_empty_file_completion_is_persisted_without_passing_result(tmp_path):
    publish(tmp_path, "empty.json", "[]")
    with SQLiteStore() as store:
        source = DirectorySource(tmp_path, dataset="orders")
        summary = worker(source, store).poll_once()
        assert (summary.records, summary.deliveries, summary.results) == (0, 1, 0)
        assert worker(source, store).poll_once().deliveries == 0
        assert store.results() == []


@pytest.mark.parametrize("max_records", [1, 100])
def test_published_file_mutation_is_detected_before_resuming(tmp_path, max_records):
    path = publish(tmp_path, "orders.json", '[{"id": 1, "amount": -1}]')
    with SQLiteStore() as store:
        source = DirectorySource(tmp_path, dataset="orders", max_records_per_poll=max_records)
        worker(source, store).poll_once()
        revision = store.checkpoint("orders").revision
        path.write_text('[{"id": 1, "amount": 10}]')
        with pytest.raises(SourceChangedError):
            worker(source, store).poll_once()
        assert store.checkpoint("orders").revision == revision
        assert len(store.incidents()) == 1


def test_missing_partial_file_is_not_silently_skipped(tmp_path):
    path = publish(tmp_path, "orders.json", '[{"id": 1, "amount": -1}]')
    with SQLiteStore() as store:
        source = DirectorySource(tmp_path, dataset="orders", max_records_per_poll=1)
        worker(source, store).poll_once()
        path.unlink()
        with pytest.raises(SourceChangedError, match="disappeared"):
            worker(source, store).poll_once()


def test_completed_files_can_be_archived(tmp_path):
    path = publish(tmp_path, "orders.json", '[{"id": 1, "amount": -1}]')
    with SQLiteStore() as store:
        source = DirectorySource(tmp_path, dataset="orders")
        worker(source, store).poll_once()
        path.unlink()
        assert worker(source, store).poll_once().records == 0


def test_parsing_error_preserves_last_successful_row(tmp_path):
    publish(tmp_path, "orders.jsonl", '{"id": 1, "amount": -1}\nnot-json\n')
    with SQLiteStore() as store:
        with pytest.raises(ValueError):
            worker(DirectorySource(tmp_path, dataset="orders"), store).poll_once()
        checkpoint = store.checkpoint("orders")
        assert checkpoint.position["files"]["orders.jsonl"]["row"] == 1
        assert not checkpoint.position["files"]["orders.jsonl"]["complete"]
        assert len(store.incidents()) == 1


def test_csv_converters_and_parser_version_binding(tmp_path):
    publish(tmp_path, "orders.csv", "id,amount\n1,-1\n2,20\n")
    with SQLiteStore() as store:
        source = DirectorySource(
            tmp_path, dataset="orders", converters={"id": int, "amount": float}
        )
        summary = worker(source, store).poll_once()
        assert (summary.records, summary.failed) == (2, 1)
        source.parser_version = "2"
        with pytest.raises(StreamConfigurationError):
            worker(source, store).poll_once()


def test_file_replay_ids_are_stable(tmp_path):
    publish(tmp_path, "orders.json", '[{"id": 1, "amount": -1}]')
    source = DirectorySource(tmp_path, dataset="orders")
    one = list(source.poll(None))
    two = list(source.poll(None))
    assert one[0].event.event_id == two[0].event.event_id
    assert one[0].position["files"]["orders.json"]["complete"] is False
    assert one[1].position["files"]["orders.json"]["complete"] is True
    source.parser_version = "2"
    assert list(source.poll(None))[0].event.event_id != one[0].event.event_id


@pytest.fixture
def database(tmp_path):
    db = create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}")
    metadata = MetaData()
    orders = Table(
        'order " rows', metadata, Column("id", Integer, primary_key=True), Column("amount", Float)
    )
    metadata.create_all(db)
    yield db, orders
    db.dispose()


def sql_source(db, table, **kwargs):
    return SQLPollingSource(
        db,
        table=table.name,
        cursor_column="id",
        source="billing-db",
        dataset="orders",
        assume_commit_ordered=True,
        **kwargs,
    )


def test_sql_append_poll_paginates_and_resumes_after_restart(database, tmp_path):
    db, table = database
    with db.begin() as connection:
        connection.execute(table.insert(), [{"id": n, "amount": -1} for n in [-2, 0, 5]])
    state = tmp_path / "quality.sqlite"
    with SQLiteStore(state) as store:
        assert worker(sql_source(db, table, batch_size=2), store).poll_once().records == 2
        assert store.checkpoint("orders").position == {"cursor": 0}
    with SQLiteStore(state) as store:
        assert worker(sql_source(db, table), store).poll_once().records == 1
        with db.begin() as connection:
            connection.execute(table.insert(), {"id": 8, "amount": 100})
        summary = worker(sql_source(db, table), store).poll_once()
        assert (summary.records, summary.failed) == (1, 0)
        assert worker(sql_source(db, table), store).poll_once().records == 0
        assert len(store.results()) == 4
        assert len(store.incidents()) == 3
    assert db.pool.checkedout() == 0


def test_sql_requires_explicit_commit_order_assumption(database):
    db, table = database
    with pytest.raises(ValueError, match="commit order"):
        SQLPollingSource(db, table=table.name, cursor_column="id", source="db")


@pytest.mark.parametrize("kind", ["text", "not_primary", "composite", "absent"])
def test_sql_rejects_unsafe_cursors(tmp_path, kind):
    db = create_engine("sqlite://")
    metadata = MetaData()
    Table(
        "bad",
        metadata,
        Column("id", String if kind == "text" else Integer, primary_key=kind != "not_primary"),
        Column("other", Integer, primary_key=kind == "composite"),
    )
    metadata.create_all(db)
    source = SQLPollingSource(
        db,
        table="bad",
        cursor_column="missing" if kind == "absent" else "id",
        source="db",
        assume_commit_ordered=True,
    )
    try:
        with pytest.raises(ValueError):
            source.open()
    finally:
        source.close()
        db.dispose()


def test_late_lower_keys_and_updates_are_outside_sql_guarantee(database):
    db, table = database
    with db.begin() as connection:
        connection.execute(table.insert(), {"id": 10, "amount": 1})
    with SQLiteStore() as store:
        worker(sql_source(db, table), store).poll_once()
        with db.begin() as connection:
            connection.execute(table.insert(), {"id": 2, "amount": -1})
            connection.execute(table.update().where(table.c.id == 10).values(amount=-1))
        # This deliberately violates the documented producer contract: use CDC instead.
        assert worker(sql_source(db, table), store).poll_once().records == 0
        assert len(store.results()) == 1


def test_sql_replay_ids_stable_and_closed_iterator_releases_connection(database):
    db, table = database
    with db.begin() as connection:
        connection.execute(table.insert(), [{"id": 1, "amount": -1}, {"id": 2, "amount": 1}])
    source = sql_source(db, table)
    source.open()
    iterator = source.poll(None)
    first = next(iterator)
    iterator.close()
    second = list(source.poll(None))[0]
    source.close()
    assert first.event.event_id == second.event.event_id
    assert db.pool.checkedout() == 0


def test_missing_directory_does_not_create_data(tmp_path):
    with SQLiteStore() as store, pytest.raises(FileNotFoundError):
        worker(DirectorySource(tmp_path / "missing", dataset="orders"), store).poll_once()
