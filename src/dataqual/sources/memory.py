from collections.abc import Iterable, Iterator, Mapping
from typing import Any

from dataqual.models import DataEvent
from dataqual.sources.base import Source


class MemorySource(Source):
    def __init__(
        self, records: Iterable[Mapping[str, Any]], *, dataset: str, source: str = "python"
    ) -> None:
        self.records, self.dataset, self.source = records, dataset, source

    def __iter__(self) -> Iterator[DataEvent]:
        for record in self.records:
            yield DataEvent(source=self.source, dataset=self.dataset, after=record)
