"""Source-independent events and structured validation results."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import uuid4

Operation = Literal["insert", "update", "delete", "snapshot"]
Severity = Literal["error", "warning"]


@dataclass(frozen=True)
class DataEvent:
    source: str
    dataset: str
    after: Mapping[str, Any] | None
    event_id: str = field(default_factory=lambda: str(uuid4()))
    operation: Operation = "insert"
    before: Mapping[str, Any] | None = None
    timestamp: datetime = field(default_factory=lambda: datetime.now(UTC))
    metadata: Mapping[str, Any] = field(default_factory=dict)
    sequence: int | None = None

    def __post_init__(self) -> None:
        if self.sequence is not None and (
            type(self.sequence) is not int or not 0 <= self.sequence <= 2**63 - 1
        ):
            raise ValueError("sequence must be a nonnegative signed 64-bit integer")
        for name in ("source", "dataset", "event_id"):
            if not isinstance(getattr(self, name), str) or not getattr(self, name).strip():
                raise ValueError(f"{name} must be a nonempty string")
        if self.operation not in {"insert", "update", "delete", "snapshot"}:
            raise ValueError(f"Unsupported operation: {self.operation}")
        if self.timestamp.tzinfo is None or self.timestamp.utcoffset() is None:
            raise ValueError("timestamp must be timezone-aware")
        if self.operation == "delete":
            if self.after is not None or self.before is None:
                raise ValueError("delete requires before and no after record")
        elif self.after is None:
            raise ValueError(f"{self.operation} requires an after record")
        for name in ("before", "after", "metadata"):
            value = getattr(self, name)
            if value is not None and (
                not isinstance(value, Mapping) or any(not isinstance(k, str) for k in value)
            ):
                raise TypeError(f"{name} must be a mapping with string keys")


@dataclass(frozen=True)
class Violation:
    rule_id: str
    code: str
    message: str
    field: str | None = None
    severity: Severity = "error"

    def __post_init__(self) -> None:
        if not self.rule_id or not self.code or not self.message:
            raise ValueError("Violation rule_id, code and message must be nonempty")
        if self.severity not in {"error", "warning"}:
            raise ValueError("severity must be error or warning")


@dataclass(frozen=True)
class ValidationResult:
    event_id: str
    source: str
    dataset: str
    contract: str
    contract_version: str
    violations: tuple[Violation, ...]
    status: Literal["passed", "failed", "skipped"]
    evaluated_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    record_key_hash: str | None = None
    disposition: Literal["applied", "replayed", "stale"] | None = None

    @property
    def passed(self) -> bool:
        """A skipped event is never advertised as passing."""
        return self.status == "passed"

    def to_dict(self) -> dict[str, Any]:
        from dataclasses import asdict

        result = asdict(self)
        result["evaluated_at"] = self.evaluated_at.isoformat()
        for key in ("record_key_hash", "disposition"):
            if result[key] is None:
                del result[key]
        return result
