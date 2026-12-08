"""Self-contained SQL example: pip install -e '.[sql]'"""

from sqlalchemy import Column, Float, Integer, MetaData, Table, create_engine

from dataqual import Contract, DataQual
from dataqual.rules import Range
from dataqual.sources import SQLSource

engine = create_engine("sqlite://")
metadata = MetaData()
orders = Table("orders", metadata, Column("id", Integer, primary_key=True), Column("amount", Float))
metadata.create_all(engine)
with engine.begin() as connection:
    connection.execute(orders.insert(), [{"id": 1, "amount": 20}, {"id": 2, "amount": -5}])
quality = DataQual()
quality.register(Contract("billing", "orders", (Range("amount", minimum=0),)))
for result in quality.run(SQLSource(engine, table="orders")):
    print(result.to_dict())
engine.dispose()
