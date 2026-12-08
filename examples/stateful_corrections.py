"""Run: python examples/stateful_corrections.py (no optional dependencies needed)."""

from pathlib import Path
from tempfile import TemporaryDirectory

from dataqual import Contract, DataEvent, SQLiteStore, StatefulDataQual
from dataqual.rules import Range, Unique


def configure(store):
    quality = StatefulDataQual(store=store)
    quality.register(
        Contract(
            "billing",
            "orders",
            (Range("amount", minimum=0), Unique("reference")),
            key=("id",),
        )
    )
    return quality


def change(key, sequence, reference, *, operation="insert", amount=10):
    return DataEvent(
        source="orders-feed",
        dataset="orders",
        event_id=f"{key}:{sequence}",
        sequence=sequence,
        operation=operation,
        after=None
        if operation == "delete"
        else {
            "id": key,
            "reference": reference,
            "amount": amount,
        },
        before={"id": key} if operation == "delete" else None,
    )


with TemporaryDirectory() as temporary:
    path = Path(temporary) / "quality.sqlite"
    first = change(1, 1, "invoice-001")
    with SQLiteStore(path) as store:
        quality = configure(store)
        quality.process(first)
        quality.process(change(2, 1, "invoice-001"))
        print("Duplicate reference:", quality.stats(contract="billing", source="orders-feed"))
        quality.process(change(2, 2, "invoice-002", operation="update"))
        print("After correction:", quality.stats(contract="billing", source="orders-feed"))
        print("Resolved incidents:", len(quality.incidents(status="resolved")))
        quality.process(change(1, 3, "invoice-001", operation="delete"))

    with SQLiteStore(path) as store:
        quality = configure(store)
        print("Replay after restart:", quality.process(first)[0].disposition)
        late = quality.process(change(1, 2, "invoice-001", amount=-5))[0]
        print("Delayed update after delete:", late.disposition)
        print("Final state:", quality.stats(contract="billing", source="orders-feed"))
