"""Synchronous, bounded-memory validation; no readiness guarantees in v0.1."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from copy import deepcopy

from dataqual.contracts import Contract
from dataqual.models import DataEvent, ValidationResult, Violation
from dataqual.storage import ResultStore


class DataQual:
    def __init__(self, *, store: ResultStore | None = None) -> None:
        self.store = store
        self._contracts: dict[str, Contract] = {}

    def register(self, contract: Contract) -> None:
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
                for rule in contract.rules:
                    try:
                        # Isolate custom rules from the caller and from other consumers.
                        violation = rule.validate(deepcopy(dict(event.after)))
                        if violation is not None:
                            if not isinstance(violation, Violation):
                                raise TypeError("Rule must return Violation or None")
                            if violation.rule_id != rule.rule_id:
                                raise ValueError("Violation rule_id does not match rule")
                            violations.append(violation)
                    except Exception as exc:
                        # Exceptions can embed private record values; omit their text.
                        violations.append(
                            Violation(
                                rule.rule_id,
                                "rule_error",
                                f"Rule execution failed ({type(exc).__name__})",
                                severity="error",
                            )
                        )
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
