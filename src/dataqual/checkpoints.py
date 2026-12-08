"""Durable delivery acknowledgment boundary, independent of any source technology."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from dataqual.models import DataEvent, ValidationResult


class CheckpointConflict(RuntimeError):
    """Another worker advanced the checkpoint; this delivery was not committed."""


class StreamConfigurationError(ValueError):
    """An existing stream cannot silently change its source or consumer contracts."""


@dataclass(frozen=True)
class Checkpoint:
    revision: int
    position: dict[str, Any] | None


@dataclass(frozen=True)
class Delivery:
    event: DataEvent | None
    position: dict[str, Any]

    def __post_init__(self) -> None:
        if not isinstance(self.position, dict):
            raise TypeError("Delivery position must be a JSON object")
        if self.event is not None and not isinstance(self.event, DataEvent):
            raise TypeError("Delivery event must be DataEvent or None")


class CheckpointStore(Protocol):
    def bind_stream(self, stream_id: str, configuration: dict) -> None: ...

    def checkpoint(self, stream_id: str) -> Checkpoint: ...

    def commit_delivery(
        self,
        stream_id: str,
        expected_revision: int,
        position: dict,
        results: Sequence[ValidationResult],
    ) -> Checkpoint:
        """Atomically save all results and advance position, or save nothing."""
        ...
