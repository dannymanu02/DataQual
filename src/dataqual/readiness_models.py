"""Partition delivery policies and fail-closed readiness reports."""

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Literal
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class DeliveryPolicy:
    min_rows: int = 1
    expected_by: str | None = None
    timezone: str = "UTC"
    day_offset: int = 0
    fold: int | None = None

    def __post_init__(self):
        if type(self.min_rows) is not int or self.min_rows < 0:
            raise ValueError("min_rows must be a nonnegative integer")
        if self.expected_by is not None:
            if not isinstance(self.expected_by, str) or not re.fullmatch(
                r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", self.expected_by
            ):
                raise ValueError("expected_by must be HH:MM")
        if type(self.day_offset) is not int:
            raise ValueError("day_offset must be an integer")
        if self.fold is not None and (type(self.fold) is not int or self.fold not in (0, 1)):
            raise ValueError("fold must be None, 0 or 1")
        if self.timezone != "UTC":
            ZoneInfo(self.timezone)

    def deadline(self, partition: str) -> datetime | None:
        if self.expected_by is None:
            return None
        day = date.fromisoformat(partition)
        if day.isoformat() != partition:
            raise ValueError("Deadline policies require YYYY-MM-DD partition labels")
        zone = UTC if self.timezone == "UTC" else ZoneInfo(self.timezone)
        local = datetime.combine(
            day + timedelta(days=self.day_offset), time.fromisoformat(self.expected_by)
        )
        candidates = [local.replace(tzinfo=zone, fold=fold) for fold in (0, 1)]
        valid = [
            d
            for d in candidates
            if d.astimezone(UTC).astimezone(zone).replace(tzinfo=None) == local
        ]
        if not valid:
            raise ValueError("Delivery deadline is a nonexistent local time")
        ambiguous = len({d.astimezone(UTC) for d in valid}) > 1
        if ambiguous and self.fold is None:
            raise ValueError("Delivery deadline is ambiguous; specify fold=0 or fold=1")
        selected = candidates[self.fold or 0] if ambiguous else valid[0]
        return selected.astimezone(UTC)


@dataclass(frozen=True)
class ReadinessReport:
    contract: str
    contract_version: str
    source: str
    dataset: str
    partition: str
    state: Literal["pending", "blocked", "ready", "stale"]
    reasons: tuple[str, ...]
    revision: int
    completed_revision: int | None
    records: int
    failed_records: int
    pending_events: int
    deadline: datetime | None
    evaluated_at: datetime

    @property
    def ready(self) -> bool:
        return self.state == "ready"


class NotReadyError(RuntimeError):
    def __init__(self, report: ReadinessReport):
        self.report = report
        super().__init__(
            f"{report.contract}/{report.partition}: {report.state} ({', '.join(report.reasons)})"
        )


class ReadinessConflictError(RuntimeError):
    """The partition changed since the caller observed its revision."""
