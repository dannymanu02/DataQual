from abc import ABC, abstractmethod
from collections.abc import Iterator

from dataqual.models import DataEvent


class Source(ABC):
    """A finite stream of events. Connectors own resources during iteration."""

    @abstractmethod
    def __iter__(self) -> Iterator[DataEvent]: ...
