"""Run with: python examples/consumer_contracts.py"""

from dataqual import Contract, DataQual, SQLiteStore
from dataqual.rules import NotNull, Range
from dataqual.sources import MemorySource

records = [
    {"cell_id": 1001, "voltage": 3.7, "temperature": 25.0},
    {"cell_id": 1002, "voltage": 3.8, "temperature": None},
    {"cell_id": 1003, "voltage": None, "temperature": 26.0},
]

with SQLiteStore() as store:
    quality = DataQual(store=store)
    for name, rules in (
        ("voltage_analysis", (NotNull("cell_id"), Range("voltage", minimum=2.5, maximum=4.2))),
        ("thermal_analysis", (NotNull("cell_id"), NotNull("temperature"))),
        ("measurement_count", (NotNull("cell_id"),)),
    ):
        quality.register(Contract(name=name, dataset="cell_measurements", rules=rules))
    counts = {
        name: {"passed": 0, "failed": 0}
        for name in ("voltage_analysis", "thermal_analysis", "measurement_count")
    }
    for result in quality.run(MemorySource(records, dataset="cell_measurements")):
        counts[result.contract][result.status] += 1
    for consumer, summary in counts.items():
        print(f"{consumer}: {summary['passed']} passed, {summary['failed']} failed")
    print(f"Incidents: {len(store.incidents())}")
