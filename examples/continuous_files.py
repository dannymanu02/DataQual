"""Completed-file discovery and durable restart, using an isolated demo directory."""

from pathlib import Path
from tempfile import TemporaryDirectory

from dataqual import Contract, DataQual, Monitor, SQLiteStore
from dataqual.rules import NotNull, Range
from dataqual.sources import DirectorySource


def run(directory: Path, store_path: Path) -> None:
    quality = DataQual()
    quality.register(Contract("billing", "orders", (NotNull("id"), Range("amount", minimum=0))))
    with SQLiteStore(store_path) as store:
        monitor = Monitor(
            quality,
            DirectorySource(directory, dataset="orders"),
            store=store,
            stream_id="orders-files",
        )
        monitor.watch(max_polls=1, on_poll=print)
        print(f"Saved incidents: {len(store.incidents())}")


with TemporaryDirectory() as temporary:
    directory = Path(temporary)
    state = directory / "quality.sqlite"
    (directory / "batch-1.jsonl").write_text('{"id": 1, "amount": -5}\n')
    # Publish the marker only after the producer has closed the data file.
    (directory / "batch-1.jsonl.done").touch()
    run(directory, state)
    # New objects and connection simulate restarting the worker.
    run(directory, state)
    (directory / "batch-2.jsonl").write_text('{"id": 2, "amount": 10}\n')
    (directory / "batch-2.jsonl.done").touch()
    run(directory, state)
