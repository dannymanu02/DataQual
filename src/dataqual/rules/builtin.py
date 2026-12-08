from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from decimal import Decimal
from numbers import Real
from typing import Any

from dataqual.models import Severity, Violation
from dataqual.rules.base import Rule


def _finite_number(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (Real, Decimal)):
        return False
    if isinstance(value, Decimal):
        return value.is_finite()
    if isinstance(value, int):
        return True
    return math.isfinite(value)


class NotNull(Rule):
    """Reject absent fields, None, and NaN. Empty strings are values."""

    def __init__(
        self, field: str, *, rule_id: str | None = None, severity: Severity = "error"
    ) -> None:
        super().__init__(rule_id or f"{field}.not_null", severity=severity)
        if not isinstance(field, str) or not field:
            raise ValueError("field must be nonempty")
        self.field = field

    def validate(self, record: Mapping[str, Any]) -> Violation | None:
        if self.field not in record:
            return self.violation("missing_field", "Required field is absent", self.field)
        value = record[self.field]
        is_nan = (
            value.is_nan()
            if isinstance(value, Decimal)
            else isinstance(value, float) and math.isnan(value)
        )
        if value is None or is_nan:
            return self.violation("null_value", "Value must not be null", self.field)
        return None


class Range(Rule):
    """Inclusive numeric range. Null and missing values fail; no string coercion."""

    def __init__(
        self,
        field: str,
        *,
        minimum: Real | Decimal | None = None,
        maximum: Real | Decimal | None = None,
        rule_id: str | None = None,
        severity: Severity = "error",
    ) -> None:
        super().__init__(rule_id or f"{field}.range", severity=severity)
        if not isinstance(field, str) or not field:
            raise ValueError("field must be nonempty")
        if minimum is None and maximum is None:
            raise ValueError("At least one range bound is required")
        if any(x is not None and not _finite_number(x) for x in (minimum, maximum)):
            raise ValueError("Range bounds must be finite numbers")
        if minimum is not None and maximum is not None and minimum > maximum:
            raise ValueError("minimum must not exceed maximum")
        self.field, self.minimum, self.maximum = field, minimum, maximum

    def validate(self, record: Mapping[str, Any]) -> Violation | None:
        if self.field not in record:
            return self.violation("missing_field", "Required field is absent", self.field)
        value = record[self.field]
        if not _finite_number(value):
            return self.violation("invalid_number", "Value must be a finite number", self.field)
        if (self.minimum is not None and value < self.minimum) or (
            self.maximum is not None and value > self.maximum
        ):
            if self.minimum is None:
                message = f"Value must be less than or equal to {self.maximum}"
            elif self.maximum is None:
                message = f"Value must be greater than or equal to {self.minimum}"
            else:
                message = f"Value must be between {self.minimum} and {self.maximum} (inclusive)"
            return self.violation(
                "out_of_range",
                message,
                self.field,
            )
        return None


Between = Range


class Predicate(Rule):
    """Custom record/cross-column check. The callable must return bool."""

    def __init__(
        self,
        rule_id: str,
        check: Callable[[Mapping[str, Any]], bool],
        *,
        message: str = "Custom condition was not met",
        field: str | None = None,
        severity: Severity = "error",
    ) -> None:
        super().__init__(rule_id, severity=severity)
        if not callable(check):
            raise TypeError("check must be callable")
        if not message:
            raise ValueError("message must be nonempty")
        self.check, self.message, self.field = check, message, field

    def validate(self, record: Mapping[str, Any]) -> Violation | None:
        outcome = self.check(record)
        if not isinstance(outcome, bool):
            raise TypeError("Predicate must return bool")
        return None if outcome else self.violation("predicate_failed", self.message, self.field)
