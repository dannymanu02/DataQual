"""DataQual: consumer-aware validation for independent data sources."""

from dataqual.contracts import Contract
from dataqual.engine import DataQual
from dataqual.models import DataEvent, ValidationResult, Violation
from dataqual.monitor import Monitor, PollSummary
from dataqual.storage import SQLiteStore

__version__ = "0.2.0"
__all__ = [
    "Contract",
    "DataEvent",
    "DataQual",
    "Monitor",
    "PollSummary",
    "SQLiteStore",
    "ValidationResult",
    "Violation",
]
