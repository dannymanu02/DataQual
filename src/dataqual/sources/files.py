"""Explicit snapshots of complete files; these connectors do not watch files."""

from __future__ import annotations

import csv
import json
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

from dataqual.models import DataEvent
from dataqual.sources.base import Source


class FileSource(Source):
    """CSV, JSON array or JSONL. CSV is text unless converters are supplied.

    CSV blank cells become None. Conversion/parsing errors abort the source,
    never silently drop records. JSON arrays are loaded in memory; JSONL streams.
    Only read completed, immutable files. Each read is a new observation.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        dataset: str,
        source: str = "files",
        converters: Mapping[str, Callable[[str], Any]] | None = None,
    ) -> None:
        self.path = Path(path)
        if self.path.suffix.lower() not in {".csv", ".json", ".jsonl", ".ndjson"}:
            raise ValueError("Supported formats: .csv, .json, .jsonl, .ndjson")
        if converters and self.path.suffix.lower() != ".csv":
            raise ValueError("converters are only supported for CSV")
        self.dataset, self.source = dataset, source
        self.converters = dict(converters or {})

    def _records(self) -> Iterator[Mapping[str, Any]]:
        with self.path.open(encoding="utf-8-sig", newline="") as handle:
            suffix = self.path.suffix.lower()
            if suffix == ".csv":
                reader = csv.DictReader(handle, strict=True)
                fields = reader.fieldnames
                if not fields or any(not f for f in fields) or len(fields) != len(set(fields)):
                    raise ValueError("CSV requires nonempty, unique column names")
                if not self.converters.keys() <= set(fields):
                    raise ValueError("CSV converters reference absent columns")
                for row in reader:
                    if None in row or any(value is None for value in row.values()):
                        raise ValueError(
                            f"CSV row has wrong number of fields at line {reader.line_num}"
                        )
                    yield {
                        key: None if value == "" else self.converters.get(key, str)(value)
                        for key, value in row.items()
                    }
            elif suffix == ".json":
                records = json.load(handle)
                if not isinstance(records, list):
                    raise ValueError("JSON source must contain an array of objects")
                yield from records
            else:
                for line in handle:
                    if line.strip():
                        yield json.loads(line)

    def __iter__(self) -> Iterator[DataEvent]:
        for number, record in enumerate(self._records(), 1):
            if not isinstance(record, dict):
                raise ValueError(f"Record {number} must be an object")
            yield DataEvent(
                source=self.source,
                dataset=self.dataset,
                after=record,
                operation="snapshot",
                metadata={"path": str(self.path), "record": number},
            )
