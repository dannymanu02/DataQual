import subprocess
import sys
from threading import Event

import pytest

from dataqual import Contract, DataEvent, DataQual, Monitor, SQLiteStore
from dataqual.checkpoints import CheckpointConflict, Delivery, StreamConfigurationError
from dataqual.rules import NotNull, Predicate
from dataqual.sources import PollingSource


class FakeSource(PollingSource):
    source = "test"
    dataset = "orders"

    def __init__(self):
        self.opened = self.closed = self.polls = self.iterators_closed = 0
        self.before_second = None
        self.settings = {"kind": "test-v1"}

    def configuration(self):
        return self.settings

    def open(self):
        self.opened += 1

    def close(self):
        self.closed += 1

    def poll(self, position):
        self.polls += 1
        start = position["cursor"] if position else 0
        try:
            for key in range(start + 1, 4):
                if key == 2 and self.before_second:
                    self.before_second()
                yield Delivery(DataEvent("test", "orders", {}, event_id=str(key)), {"cursor": key})
        finally:
            self.iterators_closed += 1


def quality(*, version="1", store=None):
    engine = DataQual(store=store)
    engine.register(Contract("billing", "orders", [NotNull("id")], version=version))
    engine.register(Contract("count", "orders", [NotNull("amount")], version=version))
    return engine


def monitor(store, source=None, engine=None, stream_id="orders"):
    return Monitor(engine or quality(), source or FakeSource(), store=store, stream_id=stream_id)


def test_monitor_commits_all_consumers_and_restart_resumes(tmp_path):
    path = tmp_path / "state.sqlite"
    source = FakeSource()
    with SQLiteStore(path) as store:
        summary = monitor(store, source).poll_once()
        assert (summary.records, summary.results, summary.failed) == (3, 6, 6)
        assert store.checkpoint("orders").position == {"cursor": 3}
        assert len(store.incidents()) == 6
    with SQLiteStore(path) as store:
        assert monitor(store).poll_once().records == 0
        assert len(store.incidents()) == 6
    assert source.opened == source.closed == source.iterators_closed == 1


def test_failure_mid_poll_preserves_only_completed_deliveries(tmp_path):
    path = tmp_path / "state.sqlite"
    source = FakeSource()

    def fail():
        raise OSError("source unavailable")

    source.before_second = fail
    with SQLiteStore(path) as store:
        with pytest.raises(OSError, match="source unavailable"):
            monitor(store, source).poll_once()
        assert store.checkpoint("orders").position == {"cursor": 1}
        assert len(store.results()) == 2
    with SQLiteStore(path) as store:
        assert monitor(store).poll_once().records == 2
        assert len(store.results()) == 6
    assert source.closed == source.iterators_closed == 1


def test_atomic_rollback_when_second_consumer_cannot_be_saved(tmp_path):
    class FailSecond(SQLiteStore):
        def _save(self, result):
            super()._save(result)
            if result.contract == "count":
                raise OSError("disk failed")

    path = tmp_path / "state.sqlite"
    with FailSecond(path) as store:
        with pytest.raises(OSError, match="disk failed"):
            monitor(store).poll_once()
        assert store.checkpoint("orders").revision == 0
        assert store.results() == store.incidents() == []
    with SQLiteStore(path) as store:
        assert monitor(store).poll_once().records == 3
        assert len(store.results()) == 6


def test_process_crash_inside_transaction_rolls_back(tmp_path):
    path = tmp_path / "state.sqlite"
    script = """
import os, sys
from dataqual import Contract, DataEvent, DataQual, SQLiteStore
from dataqual.rules import NotNull
class CrashStore(SQLiteStore):
    def _save(self, result):
        super()._save(result)
        os._exit(23)
store = CrashStore(sys.argv[1])
store.bind_stream("crash", {"kind": "test"})
engine = DataQual()
engine.register(Contract("billing", "orders", [NotNull("id")]))
results = engine.evaluate(DataEvent("test", "orders", {}, event_id="1"))
store.commit_delivery("crash", 0, {"cursor": 1}, results)
"""
    process = subprocess.run([sys.executable, "-c", script, str(path)], check=False)
    assert process.returncode == 23
    with SQLiteStore(path) as store:
        assert store.checkpoint("crash").revision == 0
        assert store.results() == store.incidents() == []


def test_stale_worker_cannot_overwrite_checkpoint_or_save_results(tmp_path):
    path = tmp_path / "state.sqlite"
    with SQLiteStore(path) as first, SQLiteStore(path) as second:
        first.bind_stream("orders", {})
        old = second.checkpoint("orders")
        first.commit_delivery("orders", 0, {"cursor": 2}, [])
        results = quality().evaluate(DataEvent("test", "orders", {}, event_id="stale"))
        with pytest.raises(CheckpointConflict):
            second.commit_delivery("orders", old.revision, {"cursor": 1}, results)
        assert second.checkpoint("orders").position == {"cursor": 2}
        assert second.results() == []


def test_contract_change_requires_explicit_replay_stream():
    with SQLiteStore() as store:
        monitor(store).poll_once()
        with pytest.raises(StreamConfigurationError):
            monitor(store, engine=quality(version="2")).poll_once()
        assert (
            monitor(store, engine=quality(version="2"), stream_id="orders-v2").poll_once().records
            == 3
        )
        assert len(store.results()) == 12


def test_same_contract_replay_does_not_duplicate_history():
    with SQLiteStore() as store:
        monitor(store).poll_once()
        assert monitor(store, stream_id="replay").poll_once().records == 3
        assert len(store.results()) == 6


def test_configuration_mutation_during_session_rejected():
    source = FakeSource()
    with SQLiteStore() as store, monitor(store, source) as worker:
        source.settings["new"] = True
        with pytest.raises(StreamConfigurationError):
            worker.poll_once()
        assert store.checkpoint("orders").revision == 0


def test_stop_between_records_commits_in_flight_record_and_closes_iterator():
    stop = Event()
    source = FakeSource()
    source.before_second = stop.set
    with SQLiteStore() as store:
        summary = monitor(store, source).poll_once(stop=stop)
        assert summary.records == 2
        assert store.checkpoint("orders").position == {"cursor": 2}
    assert source.iterators_closed == source.closed == 1


def test_watch_stops_on_callback_without_waiting_for_long_interval():
    stop = Event()
    source = FakeSource()
    summaries = []

    def finish(summary):
        summaries.append(summary)
        stop.set()

    with SQLiteStore() as store:
        monitor(store, source).watch(stop=stop, on_poll=finish, poll_interval=3600)
    assert len(summaries) == 1
    assert source.opened == source.closed == 1


def test_watch_finite_polls_and_already_stopped():
    source = FakeSource()
    with SQLiteStore() as store:
        monitor(store, source).watch(max_polls=2, poll_interval=0.001)
        assert source.polls == 2
        stop = Event()
        stop.set()
        monitor(store, source).watch(stop=stop)
        assert source.opened == 1


def test_keyboard_interrupt_releases_source():
    source = FakeSource()

    def interrupt():
        raise KeyboardInterrupt

    source.before_second = interrupt
    with SQLiteStore() as store:
        with pytest.raises(KeyboardInterrupt):
            monitor(store, source).watch()
        assert store.checkpoint("orders").position == {"cursor": 1}
    assert source.closed == source.iterators_closed == 1


def test_open_failure_is_closed():
    class Broken(FakeSource):
        def open(self):
            raise OSError("connect failed")

    source = Broken()
    with SQLiteStore() as store, pytest.raises(OSError):
        monitor(store, source).poll_once()
    assert source.closed == 1


def test_no_contract_or_wrong_event_never_advances():
    class Wrong(FakeSource):
        def poll(self, position):
            yield Delivery(DataEvent("other", "orders", {}), {"cursor": 1})

    with SQLiteStore() as store:
        with pytest.raises(ValueError, match="matching"):
            monitor(store, engine=DataQual()).poll_once()
        with pytest.raises(ValueError, match="declared"):
            monitor(store, Wrong()).poll_once()
        assert store.checkpoint("orders").revision == 0


def test_evaluate_does_not_persist_and_monitor_uses_one_store():
    with SQLiteStore() as first, SQLiteStore() as second:
        engine = quality(store=first)
        assert len(engine.evaluate(DataEvent("test", "orders", {}))) == 2
        assert first.results() == []
        with pytest.raises(ValueError, match="same store"):
            monitor(second, engine=engine)
        assert monitor(first, engine=engine).poll_once().records == 3


def test_rule_errors_are_recorded_and_acknowledged():
    engine = DataQual()
    engine.register(Contract("bad", "orders", [Predicate("broken", lambda r: 1 / 0)]))
    with SQLiteStore() as store:
        assert monitor(store, engine=engine).poll_once().failed == 3
        assert store.incidents()[0]["code"] == "rule_error"
        assert store.checkpoint("orders").position == {"cursor": 3}


@pytest.mark.parametrize("interval", [0, -1, float("nan"), float("inf"), True])
def test_watch_interval_validation(interval):
    with SQLiteStore() as store, pytest.raises(ValueError):
        monitor(store).watch(poll_interval=interval)


@pytest.mark.parametrize("polls", [0, -1, True, 1.5])
def test_watch_count_validation(polls):
    with SQLiteStore() as store, pytest.raises(ValueError):
        monitor(store).watch(max_polls=polls)
