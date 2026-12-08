"""Append-only SQL monitoring with a serialized writer; install the sql extra."""

from sqlalchemy import Column, Float, Integer, MetaData, Table, create_engine

from dataqual import Contract, DataQual, Monitor, SQLiteStore
from dataqual.rules import Range
from dataqual.sources import SQLPollingSource

database = create_engine("sqlite://")
metadata = MetaData()
orders = Table("orders", metadata, Column("id", Integer, primary_key=True), Column("amount", Float))
metadata.create_all(database)
quality = DataQual()
quality.register(Contract("billing", "orders", (Range("amount", minimum=0),)))
try:
    with SQLiteStore() as store:
        monitor = Monitor(
            quality,
            SQLPollingSource(
                database,
                table="orders",
                cursor_column="id",
                source="example-db",
                assume_commit_ordered=True,
            ),
            store=store,
            stream_id="orders-sql",
        )
        for key, amount in ((1, 10), (2, -5)):
            # Each write is committed before allocating/publishing the next key.
            with database.begin() as connection:
                connection.execute(orders.insert(), {"id": key, "amount": amount})
            print(monitor.poll_once())
        print("Repeated poll:", monitor.poll_once())
        print(f"Saved incidents: {len(store.incidents())}")
finally:
    database.dispose()
