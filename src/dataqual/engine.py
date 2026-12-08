"""Synchronous record validation; passing records do not imply partition readiness."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from copy import deepcopy

from dataqual.checkpoints import Checkpoint, CheckpointStore, Delivery
from dataqual.contracts import Contract
from dataqual.models import DataEvent, ValidationResult, Violation
from dataqual.rules import Rule, Unique
from dataqual.storage import ResultStore


def evaluate_rules(record, rules: Iterable[Rule]) -> tuple[Violation, ...]:
    violations = []
    for rule in rules:
        try:
            violation = rule.validate(deepcopy(dict(record)))
            if violation is not None:
                if not isinstance(violation, Violation):
                    raise TypeError("Rule must return Violation or None")
                if violation.rule_id != rule.rule_id:
                    raise ValueError("Violation rule_id does not match rule")
                violations.append(violation)
        except Exception as exc:
            violations.append(
                Violation(
                    rule.rule_id,
                    "rule_error",
                    f"Rule execution failed ({type(exc).__name__})",
                    severity="error",
                )
            )
    return tuple(violations)


class DataQual:
    supports_state = False

    def __init__(self, *, store: ResultStore | None = None) -> None:
        self.store = store
        self._contracts: dict[str, Contract] = {}

    def register(self, contract: Contract) -> None:
        if not self.supports_state and (
            contract.key is not None or any(isinstance(r, Unique) for r in contract.rules)
        ):
            raise ValueError("Keyed contracts and Unique require StatefulDataQual")
        if contract.name in self._contracts:
            raise ValueError(f"Contract already registered: {contract.name}")
        self._contracts[contract.name] = contract

    def matching_contracts(self, source: str, dataset: str) -> tuple[Contract, ...]:
        return tuple(
            c
            for c in self._contracts.values()
            if c.dataset == dataset and (c.source is None or c.source == source)
        )

    def process(self, event: DataEvent) -> tuple[ValidationResult, ...]:
        results = self.evaluate(event)
        if self.store is not None:
            for result in results:
                self.store.save(result)
        return results

    def evaluate(self, event: DataEvent) -> tuple[ValidationResult, ...]:
        """Evaluate without persistence; Monitor commits results with its checkpoint."""
        results = []
        for contract in self._contracts.values():
            if contract.dataset != event.dataset or (
                contract.source is not None and contract.source != event.source
            ):
                continue
            violations = []
            # Deletes cannot be evaluated as record checks, or advertised as passing.
            if event.operation != "delete":
                violations = evaluate_rules(event.after, contract.rules)
            status = (
                "skipped"
                if event.operation == "delete"
                else ("failed" if any(v.severity == "error" for v in violations) else "passed")
            )
            result = ValidationResult(
                event.event_id,
                event.source,
                event.dataset,
                contract.name,
                contract.version,
                tuple(violations),
                status,
            )
            results.append(result)
        return tuple(results)

    def run(self, events: Iterable[DataEvent]) -> Iterator[ValidationResult]:
        """Stream results. Iteration drives work; source/storage errors propagate."""
        iterator = iter(events)
        try:
            for event in iterator:
                yield from self.process(event)
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()

    def process_delivery(
        self,
        delivery: Delivery,
        *,
        store: CheckpointStore,
        stream_id: str,
        expected_revision: int,
    ) -> tuple[Checkpoint, tuple[ValidationResult, ...]]:
        results = () if delivery.event is None else self.evaluate(delivery.event)
        if delivery.event is not None and not results:
            raise ValueError("No matching contracts; checkpoint was not advanced")
        checkpoint = store.commit_delivery(stream_id, expected_revision, delivery.position, results)
        return checkpoint, results
