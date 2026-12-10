from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from dataqual import (
    Contract,
    DataEvent,
    DeliveryPolicy,
    EventConflictError,
    Monitor,
    NotReadyError,
    ReadinessConflictError,
    ReadinessDataQual,
    SQLiteStore,
    StatefulDataQual,
)
from dataqual.checkpoints import Delivery, StreamConfigurationError
from dataqual.rules import NotNull, Range, Unique
from dataqual.sources import PollingSource

DAY = "2026-12-10"
NOW = datetime(2026, 12, 10, 10, tzinfo=UTC)


def engine(store, *, min_rows=1, unique=False, policy=None, version="1"):
    q = ReadinessDataQual(store=store)
    rules = [Range("amount", minimum=0)]
    if unique:
        rules.append(Unique("reference"))
    q.register(
        Contract(
            "billing",
            "orders",
            rules,
            key=("id",),
            version=version,
            partition_by="day",
            delivery=policy or DeliveryPolicy(min_rows=min_rows),
        )
    )
    return q


def event(key=1, sequence=1, *, day=DAY, amount=10, reference="a", operation="insert"):
    return DataEvent(
        "db",
        "orders",
        None
        if operation == "delete"
        else {
            "id": key,
            "day": day,
            "amount": amount,
            "reference": reference,
        },
        event_id=f"{key}:{sequence}",
        sequence=sequence,
        operation=operation,
        before={"id": key} if operation == "delete" else None,
    )


def report(q, day=DAY, **kwargs):
    return q.readiness(contract="billing", source="db", partition=day, now=NOW, **kwargs)


def complete(q, day=DAY):
    current = report(q, day)
    return q.mark_complete(
        contract="billing", source="db", partition=day, expected_revision=current.revision, now=NOW
    )


def test_unknown_and_empty_partitions_fail_closed_unless_explicitly_allowed():
    with SQLiteStore() as store:
        q = engine(store)
        assert report(q).state == "pending"
        with pytest.raises(NotReadyError) as caught:
            q.require_ready(contract="billing", source="db", partition=DAY, now=NOW)
        assert caught.value.report.records == 0
        assert complete(q).state == "blocked"
    with SQLiteStore() as store:
        q = engine(store, min_rows=0)
        assert not report(q).ready
        assert complete(q).ready


def test_row_count_and_completion_both_required():
    with SQLiteStore() as store:
        q = engine(store, min_rows=2)
        q.process(event())
        assert report(q).state == "pending"
        assert complete(q).state == "blocked"
        q.process(event(2))
        assert report(q).state == "stale"
        assert complete(q).ready
        ready = q.require_ready(contract="billing", source="db", partition=DAY, now=NOW)
        assert ready.records == 2


def test_bad_records_block_and_correction_requires_new_completion():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event(amount=-1))
        assert complete(q).state == "blocked"
        q.process(event(sequence=2, operation="update"))
        assert report(q).state == "stale"
        assert complete(q).ready


def test_announcement_invalidates_before_validation_and_completion_cannot_jump_ahead():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event())
        ready = complete(q)
        change = event(2)
        q.announce(change)
        pending = report(q)
        assert pending.state == "stale" and pending.pending_events == 1
        assert pending.records == 1 and pending.revision > ready.revision
        with pytest.raises(NotReadyError):
            complete(q)
        q.announce(change)
        assert report(q).revision == pending.revision
        q.process(change)
        assert report(q).pending_events == 0 and not report(q).ready
        assert complete(q).ready


def test_stale_completion_and_gate_tokens_are_rejected():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event())
        old = complete(q)
        q.process(event(sequence=2, operation="update"))
        with pytest.raises(ReadinessConflictError):
            q.mark_complete(
                contract="billing",
                source="db",
                partition=DAY,
                expected_revision=old.revision,
                now=NOW,
            )
        complete(q)
        with pytest.raises(ReadinessConflictError):
            q.require_ready(
                contract="billing",
                source="db",
                partition=DAY,
                expected_revision=old.revision,
                now=NOW,
            )


def test_replay_and_stale_unannounced_changes_do_not_invalidate_ready():
    with SQLiteStore() as store:
        q = engine(store)
        current = event(sequence=5)
        q.process(current)
        ready = complete(q)
        q.process(current)
        q.announce(current)
        q.announce(event(sequence=2))
        q.process(event(sequence=2))
        assert report(q).ready and report(q).revision == ready.revision


def test_out_of_order_announced_event_clears_pending_without_undoing_newer_state():
    with SQLiteStore() as store:
        q = engine(store)
        earlier, newer = event(sequence=1, amount=-1), event(sequence=2)
        q.announce(earlier)
        q.process(newer)
        assert report(q).pending_events == 1
        assert q.process(earlier)[0].disposition == "stale"
        assert report(q).pending_events == 0 and report(q).failed_records == 0
        assert complete(q).ready


def test_conflicting_announcement_or_payload_keeps_pending_until_exact_event_arrives():
    with SQLiteStore() as store:
        q = engine(store)
        original = event()
        q.announce(original)
        with pytest.raises(EventConflictError):
            q.announce(event(amount=-1))
        with pytest.raises(EventConflictError):
            q.process(event(amount=-1))
        assert report(q).pending_events == 1 and report(q).records == 0
        q.process(original)
        assert complete(q).ready


def test_partition_move_invalidates_both_partitions_and_updates_counts():
    other = "2026-12-11"
    with SQLiteStore() as store:
        q = engine(store, min_rows=0)
        q.process(event())
        complete(q)
        complete(q, other)
        change = event(sequence=2, day=other, operation="update")
        q.announce(change)
        assert report(q).pending_events == report(q, other).pending_events == 1
        q.process(change)
        assert report(q).records == 0 and report(q, other).records == 1
        assert report(q).state == report(q, other).state == "stale"
        assert complete(q).ready and complete(q, other).ready


def test_delete_uses_tracked_partition_and_blocks_minimum_rows():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event())
        complete(q)
        q.process(event(sequence=2, operation="delete"))
        assert report(q).state == "stale" and report(q).records == 0
        assert complete(q).state == "blocked"


def test_unknown_delete_needs_partition_and_rejects_wrong_known_partition():
    with SQLiteStore() as store:
        q = engine(store)
        with pytest.raises(ValueError, match="Partition"):
            q.process(event(operation="delete"))
        q.process(event())
        deletion = replace(event(sequence=2, operation="delete"), before={"id": 1, "day": "other"})
        with pytest.raises(ValueError, match="partition"):
            q.process(deletion)
        assert report(q).records == 1


def test_cross_partition_duplicates_invalidate_earlier_ready_partition():
    other = "2026-12-11"
    with SQLiteStore() as store:
        q = engine(store, unique=True)
        q.process(event())
        complete(q)
        q.process(event(2, day=other))
        assert report(q).state == "blocked" and report(q).failed_records == 1
        assert report(q, other).state == "blocked"
        q.process(event(2, 2, day=other, reference="b", operation="update"))
        assert report(q).state == "stale"
        assert complete(q).ready and complete(q, other).ready


def test_unique_pending_changes_conservatively_block_every_partition():
    other = "2026-12-11"
    with SQLiteStore() as store:
        q = engine(store, unique=True, min_rows=0)
        q.process(event())
        complete(q)
        q.announce(event(2, day=other, reference="unrelated"))
        assert report(q).state == "stale"
        assert report(q, "unseen").pending_events == 1
        with pytest.raises(NotReadyError):
            complete(q, "unseen")
        q.process(event(2, day=other, reference="unrelated"))
        assert report(q).pending_events == 0 and not report(q).ready


def test_nonunique_pending_changes_do_not_block_unrelated_partition():
    with SQLiteStore() as store:
        q = engine(store)
        q.process(event())
        complete(q)
        q.announce(event(2, day="other"))
        assert report(q).ready


def test_warning_incidents_do_not_block_ready_partition():
    with SQLiteStore() as store:
        q = ReadinessDataQual(store=store)
        q.register(
            Contract(
                "billing",
                "orders",
                (NotNull("missing", severity="warning"),),
                key=("id",),
                partition_by="day",
                delivery=DeliveryPolicy(),
            )
        )
        q.process(event())
        assert complete(q).ready


def test_deadline_blocks_missing_data_at_exact_instant_and_late_completion_can_recover():
    deadline = datetime(2026, 12, 10, 10, tzinfo=UTC)
    with SQLiteStore() as store:
        q = engine(store, policy=DeliveryPolicy(expected_by="05:00", timezone="America/New_York"))
        args = dict(contract="billing", source="db", partition=DAY)
        assert q.readiness(**args, now=deadline - timedelta(microseconds=1)).state == "pending"
        overdue = q.readiness(**args, now=deadline)
        assert overdue.state == "blocked" and "deadline_missed" in overdue.reasons
        assert overdue.deadline == deadline
        q.process(event())
        assert complete(q).ready


def test_day_offset_and_dst_deadlines():
    policy = DeliveryPolicy(expected_by="05:00", timezone="America/New_York", day_offset=1)
    assert policy.deadline("2026-03-07") == datetime(2026, 3, 8, 9, tzinfo=UTC)
    gap = DeliveryPolicy(expected_by="02:30", timezone="America/New_York")
    with pytest.raises(ValueError, match="nonexistent"):
        gap.deadline("2026-03-08")
    repeated = DeliveryPolicy(expected_by="01:30", timezone="America/New_York")
    with pytest.raises(ValueError, match="ambiguous"):
        repeated.deadline("2026-11-01")
    assert replace(repeated, fold=0).deadline("2026-11-01") == datetime(
        2026, 11, 1, 5, 30, tzinfo=UTC
    )
    assert replace(repeated, fold=1).deadline("2026-11-01") == datetime(
        2026, 11, 1, 6, 30, tzinfo=UTC
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(min_rows=-1),
        dict(min_rows=True),
        dict(expected_by="5:00"),
        dict(expected_by="24:00"),
        dict(day_offset=True),
        dict(fold=True),
        dict(fold=3),
    ],
)
def test_invalid_policy_is_rejected(kwargs):
    with pytest.raises(ValueError):
        DeliveryPolicy(**kwargs)


def test_invalid_partition_or_naive_clock_never_passes():
    with SQLiteStore() as store:
        q = engine(store, policy=DeliveryPolicy(expected_by="05:00"))
        for partition in ("", "arbitrary", "20261210", None):
            with pytest.raises((ValueError, TypeError)):
                q.require_ready(contract="billing", source="db", partition=partition, now=NOW)
        with pytest.raises(ValueError, match="timezone-aware"):
            q.readiness(contract="billing", source="db", partition=DAY, now=datetime(2026, 12, 10))


def test_state_and_completion_survive_restart_and_contract_policy_change_is_rejected(tmp_path):
    path = tmp_path / "quality.sqlite"
    with SQLiteStore(path) as store:
        q = engine(store)
        q.process(event())
        original = complete(q)
    with SQLiteStore(path) as store:
        q = engine(store)
        assert report(q).ready and report(q).revision == original.revision
        with pytest.raises(StreamConfigurationError):
            report(engine(store, min_rows=2))
        assert report(engine(store, min_rows=2, version="2")).state == "pending"


def test_readiness_requires_opt_in_and_existing_state_needs_new_version():
    with SQLiteStore() as store:
        base = StatefulDataQual(store=store)
        base.register(Contract("billing", "orders", (Range("amount", minimum=0),), key=("id",)))
        base.process(event())
        with pytest.raises(StreamConfigurationError):
            report(engine(store))
        assert report(engine(store, version="2")).records == 0
        with pytest.raises(ValueError):
            Contract("x", "orders", (NotNull("id"),), key=("id",), partition_by="day")


class Feed(PollingSource):
    source = "db"
    dataset = "orders"

    def __init__(self, events):
        self.events = events

    def configuration(self):
        return {"kind": "readiness-test"}

    def poll(self, position):
        offset = 0 if position is None else position["offset"]
        for i in range(offset, len(self.events)):
            yield Delivery(self.events[i], {"offset": i + 1})


def test_monitor_failure_rolls_back_revision_state_and_checkpoint_but_keeps_announcement(tmp_path):
    class FailingStore(SQLiteStore):
        fail = False

        def _save(self, result):
            super()._save(result)
            if self.fail:
                raise OSError("disk failure")

    path = tmp_path / "quality.sqlite"
    with FailingStore(path) as store:
        q = engine(store)
        q.process(event())
        complete(q)
        change = event(sequence=2, amount=-1, operation="update")
        q.announce(change)
        pending = report(q)
        store.fail = True
        with pytest.raises(OSError):
            Monitor(q, Feed([change]), store=store, stream_id="feed").poll_once()
        assert report(q).revision == pending.revision
        assert report(q).pending_events == 1 and report(q).failed_records == 0
        assert store.checkpoint("feed").revision == 0
    with SQLiteStore(path) as store:
        q = engine(store)
        Monitor(q, Feed([change]), store=store, stream_id="feed").poll_once()
        assert report(q).pending_events == 0 and report(q).failed_records == 1
        assert report(q).state == "blocked"


def test_invalid_partition_rolls_back_other_consumers_and_memberships():
    with SQLiteStore() as store:
        q = engine(store)
        q.register(
            Contract(
                "other",
                "orders",
                (NotNull("id"),),
                key=("id",),
                partition_by="absent",
                delivery=DeliveryPolicy(),
            )
        )
        with pytest.raises(ValueError):
            q.process(event())
        assert report(q).records == 0 and store.results() == []
