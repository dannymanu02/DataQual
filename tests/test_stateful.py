import random
import subprocess
import sys
from collections import Counter
from dataclasses import replace

import pytest

from dataqual import (
    Contract,
    DataEvent,
    DataQual,
    EventConflictError,
    Monitor,
    SequenceConflictError,
    SQLiteStore,
    StatefulDataQual,
)
from dataqual.checkpoints import CheckpointConflict, Delivery, StreamConfigurationError
from dataqual.identity import record_key
from dataqual.rules import NotNull, Predicate, Range, Unique
from dataqual.sources import PollingSource


def engine(store, *, version="1", rules=None, name="billing"):
    result = StatefulDataQual(store=store)
    result.register(
        Contract(
            name,
            "orders",
            rules or (Range("amount", minimum=0), Unique("email")),
            version=version,
            key=("id",),
        )
    )
    return result


def event(
    key=1,
    sequence=1,
    *,
    amount=10,
    email="a",
    operation="insert",
    event_id=None,
    source="db",
    before=None,
):
    return DataEvent(
        source=source,
        dataset="orders",
        event_id=event_id or f"{key}:{sequence}",
        after=None if operation == "delete" else {"id": key, "amount": amount, "email": email},
        before=({"id": key} if before is None else before) if operation == "delete" else before,
        operation=operation,
        sequence=sequence,
    )


def stats(q):
    return q.stats(contract="billing", source="db")


def test_correction_resolves_and_recurrence_opens_new_incident():
    with SQLiteStore() as store:
        q = engine(store)
        assert not q.process(event(amount=-1))[0].passed
        original = q.incidents()[0]
        q.process(event(sequence=2, amount=-2, operation="update"))
        assert q.incidents()[0]["id"] == original["id"]
        q.process(event(sequence=3, amount=2, operation="update"))
        assert q.incidents() == []
        resolved = q.incidents(status="resolved")[0]
        assert resolved["opened_event_id"] == "1:1"
        assert resolved["resolved_event_id"] == "1:3"
        q.process(event(sequence=4, amount=-3, operation="update"))
        assert q.incidents()[0]["id"] != original["id"]
        assert len(q.incidents(status="all")) == 2
        assert stats(q) == {"records": 1, "open_incidents": 1, "failed_records": 1}


def test_unique_flags_all_participants_and_update_resolves_everyone():
    with SQLiteStore() as store:
        q = engine(store)
        first = q.process(event(1))[0]
        assert first.passed
        assert not q.process(event(2))[0].passed
        assert {i["key_hash"] for i in q.incidents()} == {
            record_key({"id": 1}, ("id",)),
            record_key({"id": 2}, ("id",)),
        }
        assert stats(q)["failed_records"] == 2
        q.process(event(2, 2, email="b", operation="update"))
        assert q.incidents() == []
        assert len(q.incidents(status="resolved")) == 2
        assert stats(q)["records"] == 2
        # Historical evaluation of record 1 is immutable even when its current state changed.
        historical = next(r for r in store.results() if r["event_id"] == "1:1")
        assert historical["status"] == "passed"


def test_group_of_three_remains_duplicate_until_only_one_survives():
    with SQLiteStore() as store:
        q = engine(store)
        for key in (1, 2, 3):
            q.process(event(key))
        assert len(q.incidents()) == 3
        q.process(event(1, 2, operation="delete"))
        assert len(q.incidents()) == 2
        q.process(event(2, 2, operation="delete"))
        assert q.incidents() == []
        assert stats(q)["records"] == 1


def test_moving_between_duplicate_groups_updates_old_and_new_members():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event(1, email="a"))
        q.process(event(2, email="a"))
        q.process(event(3, email="b"))
        q.process(event(2, 2, email="b", operation="update"))
        assert {i["key_hash"] for i in q.incidents()} == {
            record_key({"id": 2}, ("id",)),
            record_key({"id": 3}, ("id",)),
        }


def test_duplicate_resolution_preserves_unrelated_row_failures():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event(1, amount=-1))
        q.process(event(2))
        q.process(event(2, 2, operation="delete"))
        assert [i["code"] for i in q.incidents()] == ["out_of_range"]


def test_replay_retains_original_result_without_resurrecting_resolved_issue(tmp_path):
    path = tmp_path / "state.sqlite"
    bad = event(amount=-1)
    with SQLiteStore(path) as store:
        q = engine(store)
        original = q.process(bad)[0]
        q.process(event(sequence=2, amount=10, operation="update"))
    with SQLiteStore(path) as store:
        q = engine(store)
        replay = q.process(bad)[0]
        assert replay.disposition == "replayed" and not replay.passed
        assert replay.evaluated_at == original.evaluated_at
        assert q.incidents() == []
        assert len(store.results()) == 2
        assert stats(q)["records"] == 1


def test_old_updates_cannot_reopen_incidents_or_resurrect_deleted_record():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event(sequence=10))
        late = q.process(event(sequence=5, amount=-1, operation="update"))[0]
        assert late.status == "skipped" and late.disposition == "stale"
        q.process(event(sequence=20, operation="delete"))
        assert q.process(event(sequence=15))[0].disposition == "stale"
        assert q.incidents() == [] and stats(q)["records"] == 0
        q.process(event(sequence=21))
        assert stats(q)["records"] == 1


def test_delete_before_initial_insert_retains_tombstone():
    with SQLiteStore() as store:
        q = engine(store)
        assert q.process(event(sequence=3, operation="delete"))[0].status == "skipped"
        assert stats(q)["records"] == 0
        assert q.process(event(sequence=1))[0].disposition == "stale"
        assert stats(q)["records"] == 0


def test_same_id_changed_payload_and_same_sequence_new_id_are_rejected():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event())
        with pytest.raises(EventConflictError):
            q.process(event(amount=-2))
        with pytest.raises(SequenceConflictError):
            q.process(event(event_id="other"))
        assert stats(q)["records"] == len(store.results()) == 1
        assert q.incidents() == []


def test_namespaces_isolate_sources_consumers_and_versions():
    with SQLiteStore() as store:
        q = engine(store)
        q.register(Contract("count", "orders", (NotNull("id"),), key=("id",)))
        q.process(event(1, source="db"))
        q.process(event(2, source="other"))
        assert q.incidents() == []
        q.process(event(3, source="db"))
        assert len(q.incidents(contract="billing", source="db", version="1")) == 2
        assert q.incidents(contract="count") == []
        newer = engine(store, version="2")
        newer.process(event(1, source="db"))
        assert newer.stats(contract="billing", source="db")["records"] == 1
        assert newer.incidents(version="2") == []


def test_composite_key_and_uniqueness():
    with SQLiteStore() as store:
        q = StatefulDataQual(store=store)
        q.register(Contract("a", "orders", (Unique(["tenant", "email"]),), key=("tenant", "id")))
        for eid, tenant, key in (("1", "x", 1), ("2", "y", 1), ("3", "x", 2)):
            q.process(
                DataEvent(
                    "db",
                    "orders",
                    {"tenant": tenant, "id": key, "email": "same"},
                    event_id=eid,
                    sequence=1,
                )
            )
        assert len(q.incidents()) == 2
        assert q.stats(contract="a", source="db")["records"] == 3


@pytest.mark.parametrize(
    "value,code",
    [
        (None, "null_value"),
        ([], "invalid_unique_value"),
        ({}, "invalid_unique_value"),
        (float("nan"), "invalid_unique_value"),
    ],
)
def test_invalid_unique_values_are_quality_incidents(value, code):
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event(email=value))
        assert q.incidents()[0]["code"] == code


def test_unique_missing_null_policy_and_typed_values():
    with SQLiteStore() as store:
        q = engine(store, rules=(Unique("email", ignore_nulls=True),))
        for key, value in enumerate([None, None, 1, 1.0, True, "1"], 1):
            assert q.process(event(key, email=value))[0].passed
        missing = replace(event(10), after={"id": 10})
        assert q.process(missing)[0].violations[0].code == "missing_field"
        assert stats(q)["records"] == 7


def test_warning_duplicates_do_not_count_as_failed_records():
    with SQLiteStore() as store:
        q = engine(store, rules=(Unique("email", severity="warning"),))
        q.process(event(1))
        assert q.process(event(2))[0].passed
        assert stats(q) == {"records": 2, "open_incidents": 2, "failed_records": 0}


def test_rule_execution_error_persists_as_open_error_then_resolves():
    def validate(r):
        return 1 / r["amount"] > 0

    with SQLiteStore() as store:
        q = engine(store, rules=(Predicate("inverse", validate, severity="warning"),))
        q.process(event(amount=0))
        assert q.incidents()[0]["code"] == "rule_error"
        assert stats(q)["failed_records"] == 1
        q.process(event(sequence=2, amount=2))
        assert q.incidents() == []


@pytest.mark.parametrize("key", [None, True, 1.0, [], {}])
def test_invalid_record_keys_abort_without_partial_state(key):
    with SQLiteStore() as store:
        q = engine(store)
        with pytest.raises(ValueError, match="key"):
            q.process(event(key))
        assert store.results() == []
        assert stats(q)["records"] == 0


def test_sequences_and_key_changing_updates_are_explicit():
    with SQLiteStore() as store:
        q = engine(store)
        with pytest.raises(ValueError, match="sequence"):
            q.process(replace(event(), sequence=None))
        with pytest.raises(ValueError, match="Key-changing"):
            q.process(event(2, operation="update", before={"id": 1}))
        for seq in (-1, True, 1.5, 2**63):
            with pytest.raises(ValueError):
                replace(event(), sequence=seq)


def test_same_version_configuration_change_rejected():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event())
        changed = engine(
            store, rules=(Unique("amount", rule_id="email.unique"), Range("amount", minimum=0))
        )
        with pytest.raises(StreamConfigurationError):
            changed.process(event(2))


def test_stateless_history_requires_new_version_for_stateful_bootstrap():
    with SQLiteStore() as store:
        plain = DataQual(store=store)
        plain.register(Contract("billing", "orders", (NotNull("id"),)))
        plain.process(event())
        q = engine(store)
        with pytest.raises(StreamConfigurationError, match="stateless history"):
            q.process(event())
        assert engine(store, version="2").process(event())[0].passed


def test_stateful_is_explicit_and_pure_evaluate_is_rejected():
    with pytest.raises(ValueError, match="StatefulDataQual"):
        DataQual().register(Contract("a", "orders", (Unique("email"),)))
    with pytest.raises(ValueError):
        Contract("a", "orders", (NotNull("id"),), key="id")
    with SQLiteStore() as store:
        with pytest.raises(ValueError, match="key"):
            StatefulDataQual(store=store).register(Contract("a", "orders", (NotNull("id"),)))
        with pytest.raises(RuntimeError, match="atomic"):
            engine(store).evaluate(event())


def test_raw_records_keys_and_unique_values_not_persisted():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event("private-key", email="private@example.org", event_id="opaque-event"))
        dump = "\n".join(store._connection.iterdump())
        assert "private-key" not in dump
        assert "private@example.org" not in dump
        with pytest.raises(TypeError, match="normalize"):
            q.process(replace(event(2), after={"id": 2, "amount": object()}))


def test_randomized_changes_match_full_recomputation_after_every_event(tmp_path):
    rng = random.Random(4701)
    changes = []
    for key in range(8):
        for seq in range(1, 8):
            changes.append(
                event(
                    key,
                    seq,
                    amount=rng.choice([-1, 2]),
                    email=rng.choice(["a", "b", "c"]),
                    operation=rng.choice(["insert", "update", "delete"]),
                )
            )
    rng.shuffle(changes)
    current, versions = {}, {}
    with SQLiteStore(tmp_path / "state.sqlite") as store:
        q = engine(store)
        for change in changes:
            q.process(change)
            record = change.after if change.after is not None else change.before
            key = record["id"]
            if change.sequence > versions.get(key, -1):
                versions[key] = change.sequence
                if change.operation == "delete":
                    current.pop(key, None)
                else:
                    current[key] = record
            groups = Counter(r["email"] for r in current.values())
            expected = set()
            for row in current.values():
                hashed = record_key(row, ("id",))
                if row["amount"] < 0:
                    expected.add((hashed, "amount.range"))
                if groups[row["email"]] > 1:
                    expected.add((hashed, "email.unique"))
            assert {(i["key_hash"], i["rule_id"]) for i in q.incidents()} == expected
            assert stats(q) == {
                "records": len(current),
                "open_incidents": len(expected),
                "failed_records": len({key for key, _ in expected}),
            }
            if rng.random() < 0.3:
                before = stats(q)
                assert q.process(change)[0].disposition == "replayed"
                assert stats(q) == before


class Feed(PollingSource):
    source = "db"
    dataset = "orders"

    def __init__(self, events):
        self.events = events

    def configuration(self):
        return {"kind": "test-feed"}

    def poll(self, position):
        start = 0 if position is None else position["offset"]
        for offset in range(start, len(self.events)):
            yield Delivery(self.events[offset], {"offset": offset + 1})


def test_monitor_state_and_checkpoint_restart_together(tmp_path):
    path = tmp_path / "state.sqlite"
    events = [event(1), event(2), event(2, 2, operation="delete")]
    with SQLiteStore(path) as store:
        q = engine(store)
        summary = Monitor(q, Feed(events), store=store, stream_id="feed").poll_once()
        assert summary.records == 3
        assert q.incidents() == []
    with SQLiteStore(path) as store:
        q = engine(store)
        assert Monitor(q, Feed(events), store=store, stream_id="feed").poll_once().records == 0
        assert store.checkpoint("feed").position == {"offset": 3}
        assert stats(q)["records"] == 1


def test_atomic_failure_rolls_back_neighbor_incidents_state_and_checkpoint(tmp_path):
    class FailStore(SQLiteStore):
        fail = False

        def _save(self, result):
            super()._save(result)
            if self.fail:
                raise OSError("save failed")

    with FailStore(tmp_path / "state.sqlite") as store:
        q = engine(store)
        q.process(event(1))
        store.fail = True
        monitor = Monitor(q, Feed([event(2)]), store=store, stream_id="feed")
        with pytest.raises(OSError):
            monitor.poll_once()
        assert q.incidents() == []
        assert stats(q)["records"] == 1
        assert store.checkpoint("feed").revision == 0
        store.fail = False
        assert monitor.poll_once().records == 1
        assert len(q.incidents()) == 2


def test_later_consumer_failure_rolls_back_earlier_consumer():
    with SQLiteStore() as store:
        q = engine(store)
        q.register(Contract("other", "orders", (NotNull("email"),), key=("absent",)))
        with pytest.raises(ValueError):
            q.process(event())
        assert stats(q)["records"] == 0
        assert store.results() == q.incidents() == []


def test_stale_checkpoint_cannot_commit_record_state():
    with SQLiteStore() as store:
        q = engine(store)
        store.bind_stream("feed", {})
        store.commit_delivery("feed", 0, {"offset": 1}, [])
        with pytest.raises(CheckpointConflict):
            q.process_delivery(
                Delivery(event(), {"offset": 2}), store=store, stream_id="feed", expected_revision=0
            )
        assert stats(q)["records"] == 0


def test_process_crash_rolls_back_state_and_new_incidents(tmp_path):
    path = tmp_path / "state.sqlite"
    with SQLiteStore(path) as store:
        engine(store).process(event(1))
    script = """
import os, sys
from dataqual import Contract, DataEvent, SQLiteStore, StatefulDataQual
from dataqual.rules import Range, Unique
class CrashStore(SQLiteStore):
    def _save(self, result):
        super()._save(result)
        os._exit(23)
store = CrashStore(sys.argv[1])
q = StatefulDataQual(store=store)
rules = (Range("amount", minimum=0), Unique("email"))
q.register(Contract("billing", "orders", rules, key=("id",)))
q.process(DataEvent("db", "orders", {"id":2,"amount":10,"email":"a"}, event_id="2:1", sequence=1))
"""
    result = subprocess.run([sys.executable, "-c", script, str(path)], check=False)
    assert result.returncode == 23
    with SQLiteStore(path) as store:
        q = engine(store)
        assert stats(q)["records"] == 1 and q.incidents() == []
        q.process(event(2))
        assert len(q.incidents()) == 2


def test_reentrant_predicate_cannot_commit_or_rollback_outer_transaction():
    with SQLiteStore() as store:
        q = StatefulDataQual(store=store)

        def recursive(record):
            q.process(event(99))
            return True

        q.register(Contract("billing", "orders", (Predicate("recursive", recursive),), key=("id",)))
        result = q.process(event())[0]
        assert result.violations[0].code == "rule_error"
        assert stats(q)["records"] == 1
        assert len(store.results()) == 1
        assert len(q.incidents()) == 1


def test_nested_public_store_write_cannot_commit_outer_state():
    with SQLiteStore() as store:
        q = StatefulDataQual(store=store)

        def side_effect(record):
            store.bind_stream("illegal", {})
            return True

        q.register(
            Contract("billing", "orders", (Predicate("side_effect", side_effect),), key=("id",))
        )
        assert q.process(event())[0].violations[0].code == "rule_error"
        assert stats(q)["records"] == 1
        with pytest.raises(KeyError):
            store.checkpoint("illegal")
