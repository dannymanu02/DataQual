"""Append-only SQL polling with deliberately narrow ordering guarantees."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from typing import TYPE_CHECKING

from dataqual.checkpoints import Delivery
from dataqual.models import DataEvent
from dataqual.sources.polling import PollingSource

if TYPE_CHECKING:
    from sqlalchemy import Engine


class SQLPollingSource(PollingSource):
    """Poll a unique integer primary key, strictly increasing in COMMIT order.

    An auto-increment/sequence alone does not guarantee commit order. The caller
    must enforce append-only, immutable records and ordered publication (e.g. a
    single serialized writer). No updates, deletes, late lower keys, or CDC.
    `source` must identify the logical database uniquely and remain stable.
    """

    def __init__(
        self,
        engine: Engine,
        *,
        table: str,
        cursor_column: str,
        source: str,
        assume_commit_ordered: bool = False,
        dataset: str | None = None,
        schema: str | None = None,
        batch_size: int = 1000,
    ) -> None:
        if assume_commit_ordered is not True:
            raise ValueError(
                "SQL polling requires assume_commit_ordered=True and producer-enforced "
                "append-only records with increasing keys in commit order; "
                "sequences are insufficient"
            )
        if not all(isinstance(x, str) and x.strip() for x in (table, cursor_column, source)):
            raise ValueError("table, cursor_column and source must be nonempty strings")
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        self.engine, self.table, self.cursor_column = engine, table, cursor_column
        self.source, self.dataset, self.schema = source, dataset or table, schema
        self.batch_size = batch_size
        self._table = None

    def configuration(self) -> dict:
        # Deliberately exclude connection URLs and credentials.
        return {
            "kind": "sql-append-only-v1",
            "table": self.table,
            "schema": self.schema,
            "cursor_column": self.cursor_column,
        }

    def open(self) -> None:
        try:
            from sqlalchemy import Integer, MetaData, Table
        except ImportError as exc:
            raise ImportError(
                'SQLPollingSource requires pip install "dataqual-engine[sql]"'
            ) from exc
        with self.engine.connect() as connection:
            table = Table(self.table, MetaData(), schema=self.schema, autoload_with=connection)
        if self.cursor_column not in table.c:
            raise ValueError("Cursor column does not exist")
        column = table.c[self.cursor_column]
        if [c.name for c in table.primary_key.columns] != [self.cursor_column] or not isinstance(
            column.type, Integer
        ):
            raise ValueError("Cursor must be the table's single integer primary key")
        self._table = table

    def close(self) -> None:
        self._table = None

    def poll(self, position: dict | None) -> Iterator[Delivery]:
        from sqlalchemy import select

        if self._table is None:
            raise RuntimeError("Source must be opened before polling")
        column = self._table.c[self.cursor_column]
        query = select(self._table).order_by(column).limit(self.batch_size)
        last = None if position is None else position["cursor"]
        if last is not None:
            if isinstance(last, bool) or not isinstance(last, int):
                raise ValueError("SQL checkpoint cursor must be an integer")
            query = query.where(column > last)
        with self.engine.connect() as connection, connection.execute(query) as rows:
            for row in rows.mappings():
                cursor = row[self.cursor_column]
                if isinstance(cursor, bool) or not isinstance(cursor, int):
                    raise ValueError("Source returned a non-integer cursor")
                if last is not None and cursor <= last:
                    raise ValueError("Source cursor did not increase")
                identity = json.dumps([self.configuration(), cursor], sort_keys=True)
                yield Delivery(
                    DataEvent(
                        source=self.source,
                        dataset=self.dataset,
                        after=dict(row),
                        event_id="sql:" + hashlib.sha256(identity.encode()).hexdigest(),
                        metadata={"cursor": cursor},
                    ),
                    {"cursor": cursor},
                )
                last = cursor
