from abc import ABC, abstractmethod
from collections.abc import Iterator

from dataqual.checkpoints import Delivery


class PollingSource(ABC):
    """Finite polls with replayable IDs and explicit lifecycle.

    Yield each event with its *next* JSON checkpoint. A None event acknowledges
    source progress without a record (for example, the end of an empty file).
    Never acknowledge externally or mutate previously yielded positions. The
    monitor's atomic commit is the acknowledgment. Polls must terminate.
    """

    source: str
    dataset: str

    @abstractmethod
    def configuration(self) -> dict:
        """JSON-compatible, credential-free description; changes require a new stream."""

    def open(self) -> None:
        """Acquire resources. Called once per watch session or standalone poll."""
        return None

    @abstractmethod
    def poll(self, position: dict | None) -> Iterator[Delivery]: ...

    def close(self) -> None:
        """Release resources; must also be safe after a partially failed open."""
        return None
