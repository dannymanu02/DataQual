import math
from collections.abc import Mapping, Sequence
from typing import Any

from dataqual.identity import fingerprint
from dataqual.models import Severity, Violation
from dataqual.rules.base import Rule


class Unique(Rule):
    """Uniqueness among active records of one source/dataset/consumer version.

    Values are typed: 1, 1.0, True and '1' are distinct. Missing fields always fail;
    null values fail unless ignore_nulls=True. Containers and nonfinite numbers fail.
    """

    def __init__(
        self,
        fields: Sequence[str],
        *,
        rule_id: str | None = None,
        severity: Severity = "error",
        ignore_nulls: bool = False,
    ) -> None:
        if isinstance(fields, str):
            fields = (fields,)
        self.fields = tuple(fields)
        if (
            not self.fields
            or any(not isinstance(f, str) or not f for f in self.fields)
            or len(set(self.fields)) != len(self.fields)
        ):
            raise ValueError("Unique requires distinct, nonempty field names")
        if type(ignore_nulls) is not bool:
            raise ValueError("ignore_nulls must be bool")
        super().__init__(rule_id or ".".join(self.fields) + ".unique", severity=severity)
        self.ignore_nulls = ignore_nulls

    def validate(self, record: Mapping[str, Any]) -> Violation | None:
        raise RuntimeError("Unique requires StatefulDataQual")

    def inspect(self, record: Mapping[str, Any]) -> tuple[str | None, Violation | None]:
        for field in self.fields:
            if field not in record:
                return None, self.violation("missing_field", "Unique field is absent", field)
        values = [record[field] for field in self.fields]
        if any(value is None for value in values):
            if self.ignore_nulls:
                return None, None
            return None, self.violation("null_value", "Unique fields must not be null")
        if any(
            type(v) not in (str, int, float, bool) or (type(v) is float and not math.isfinite(v))
            for v in values
        ):
            return None, self.violation(
                "invalid_unique_value", "Unique fields require finite scalars"
            )
        return fingerprint(values), None

    def duplicate(self) -> Violation:
        return self.violation("duplicate_value", "Values must be unique across active records")
