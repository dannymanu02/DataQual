"""DataQual: consumer-aware validation for independent data sources."""

from dataqual.contracts import Contract
from dataqual.engine import DataQual
from dataqual.models import DataEvent, ValidationResult, Violation
from dataqual.monitor import Monitor, PollSummary
from dataqual.readiness import ReadinessDataQual
from dataqual.readiness_models import (
    DeliveryPolicy,
    NotReadyError,
    ReadinessConflictError,
    ReadinessReport,
)
from dataqual.stateful import EventConflictError, SequenceConflictError, StatefulDataQual
from dataqual.storage import SQLiteStore

__version__ = "0.4.0"
__all__ = [
    "Contract",
    "DataEvent",
    "DataQual",
    "Monitor",
    "PollSummary",
    "SQLiteStore",
    "StatefulDataQual",
    "EventConflictError",
    "SequenceConflictError",
    "ValidationResult",
    "Violation",
    "ReadinessDataQual",
    "DeliveryPolicy",
    "ReadinessReport",
    "NotReadyError",
    "ReadinessConflictError",
]
