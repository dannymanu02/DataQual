"""Run: python examples/pipeline_readiness.py (no optional dependencies required)."""

from dataqual import (
    Contract,
    DataEvent,
    DeliveryPolicy,
    NotReadyError,
    ReadinessDataQual,
    SQLiteStore,
)
from dataqual.rules import Range

PARTITION = "2026-12-10"
scope = {"contract": "billing", "source": "orders-feed", "partition": PARTITION}


def change(sequence, amount):
    return DataEvent(
        "orders-feed",
        "orders",
        {"id": 1, "day": PARTITION, "amount": amount},
        event_id=f"change-{sequence}",
        sequence=sequence,
        operation="insert" if sequence == 1 else "update",
    )


with SQLiteStore() as store:
    quality = ReadinessDataQual(store=store)
    quality.register(
        Contract(
            "billing",
            "orders",
            (Range("amount", minimum=0),),
            key=("id",),
            partition_by="day",
            delivery=DeliveryPolicy(min_rows=1),
        )
    )
    print("Before arrival:", quality.readiness(**scope).state)
    quality.process(change(1, 10))
    observed = quality.readiness(**scope)
    quality.mark_complete(**scope, expected_revision=observed.revision)
    ticket = quality.require_ready(**scope)
    print("Initial delivery:", ticket.state)

    correction = change(2, -5)
    quality.announce(correction)  # Persist this before buffering/queueing the change.
    print("Queued change:", quality.readiness(**scope).state)
    try:
        quality.require_ready(**scope)
    except NotReadyError as exc:
        print("Pipeline stopped:", ", ".join(exc.report.reasons))
    quality.process(correction)
    print("Invalid update:", quality.readiness(**scope).state)

    quality.process(change(3, 20))
    observed = quality.readiness(**scope)
    # The producer/adapter confirms that this revised delivery is complete.
    quality.mark_complete(**scope, expected_revision=observed.revision)
    print("Corrected delivery:", quality.require_ready(**scope).state)
