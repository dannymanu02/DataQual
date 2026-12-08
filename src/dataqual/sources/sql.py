"""Optional SQLAlchemy table snapshot connector (not CDC or polling)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING

from dataqual.models import DataEvent
from dataqual.sources.base import Source

if TYPE_CHECKING:
    from sqlalchemy import Engine


class SQLSource(Source):
    """Stream a table using a caller-owned SQLAlchemy engine.

    Caller controls credentials, isolation level and engine disposal. Snapshot
    consistency and streaming support depend on the selected database/driver.
    """

    def __init__(
        self,
        engine: Engine,
        *,
        table: str,
        dataset: str | None = None,
        source: str = "sql",
        schema: str | None = None,
        batch_size: int = 1000,
    ) -> None:
        if not table:
            raise ValueError("table must be nonempty")
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        self.engine, self.table, self.schema = engine, table, schema
        self.dataset, self.source = dataset or table, source
        self.batch_size = batch_size

    def __iter__(self) -> Iterator[DataEvent]:
        try:
            from sqlalchemy import MetaData, Table, select
        except ImportError as exc:
            raise ImportError('SQLSource requires pip install "dataqual-engine[sql]"') from exc
        with self.engine.connect() as connection:
            table = Table(self.table, MetaData(), schema=self.schema, autoload_with=connection)
            with connection.execution_options(yield_per=self.batch_size).execute(
                select(table)
            ) as rows:
                for row in rows.mappings():
                    yield DataEvent(
                        source=self.source,
                        dataset=self.dataset,
                        after=dict(row),
                        operation="snapshot",
                    )
