from dataclasses import dataclass

from dataqual.readiness_models import DeliveryPolicy
from dataqual.rules import Rule


@dataclass(frozen=True)
class Contract:
    name: str
    dataset: str
    rules: tuple[Rule, ...]
    source: str | None = None
    version: str = "1"
    key: tuple[str, ...] | None = None
    partition_by: str | None = None
    delivery: DeliveryPolicy | None = None

    def __post_init__(self) -> None:
        if (self.partition_by is None) != (self.delivery is None):
            raise ValueError("partition_by and delivery must be configured together")
        if self.partition_by is not None:
            if not isinstance(self.partition_by, str) or not self.partition_by.strip():
                raise ValueError("partition_by must be a nonempty field name")
            if self.key is None or not isinstance(self.delivery, DeliveryPolicy):
                raise ValueError("Readiness contracts require a key and DeliveryPolicy")
        if self.key is not None:
            if isinstance(self.key, str):
                raise ValueError("key must be a sequence of field names, not a string")
            object.__setattr__(self, "key", tuple(self.key))
            if (
                not self.key
                or any(not isinstance(k, str) or not k for k in self.key)
                or len(set(self.key)) != len(self.key)
            ):
                raise ValueError("key must contain distinct, nonempty field names")
        for field in ("name", "dataset", "version"):
            value = getattr(self, field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field} must be a nonempty string")
        if self.source is not None and (
            not isinstance(self.source, str) or not self.source.strip()
        ):
            raise ValueError("source must be None or a nonempty string")
        object.__setattr__(self, "rules", tuple(self.rules))
        if not self.rules or not all(isinstance(rule, Rule) for rule in self.rules):
            raise ValueError("Contract requires at least one Rule")
        ids = [rule.rule_id for rule in self.rules]
        if len(set(ids)) != len(ids):
            raise ValueError("Rule IDs must be unique within a contract")
