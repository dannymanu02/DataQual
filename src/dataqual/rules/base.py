"""Rules return diagnostics; the engine owns routing and failure isolation."""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import Any

from dataqual.models import Severity, Violation


class Rule(ABC):
    def __init__(self, rule_id: str, *, severity: Severity = "error") -> None:
        if not isinstance(rule_id, str) or not rule_id.strip():
            raise ValueError("rule_id must be nonempty")
        if severity not in {"error", "warning"}:
            raise ValueError("severity must be error or warning")
        self.rule_id = rule_id
        self.severity = severity

    @abstractmethod
    def validate(self, record: Mapping[str, Any]) -> Violation | None:
        """Return one violation or None. Unexpected exceptions fail validation."""

    def violation(self, code: str, message: str, field: str | None = None) -> Violation:
        return Violation(self.rule_id, code, message, field, self.severity)
