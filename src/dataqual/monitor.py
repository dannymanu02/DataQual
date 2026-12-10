"""Synchronous polling with atomic result/checkpoint persistence and cooperative stop."""

from __future__ import annotations

import math
from collections.abc import Callable
from copy import deepcopy
from dataclasses import asdict, dataclass
from threading import Event

from dataqual.checkpoints import CheckpointStore, StreamConfigurationError
from dataqual.engine import DataQual
from dataqual.sources.polling import PollingSource


@dataclass
class PollSummary:
    deliveries: int = 0
    records: int = 0
    results: int = 0
    failed: int = 0


class Monitor:
    """One active worker per stream. Conflicting workers fail instead of overwriting.

    The supplied checkpoint store owns monitoring persistence; engine.store must
    either be None or that same instance. Connector/storage errors propagate.
    """

    def __init__(
        self,
        quality: DataQual,
        source: PollingSource,
        *,
        store: CheckpointStore,
        stream_id: str,
    ) -> None:
        if quality.store is not None and quality.store is not store:
            raise ValueError("Monitor and DataQual must use the same store")
        self.quality, self.source, self.store, self.stream_id = quality, source, store, stream_id
        self._opened = False
        self._configuration: dict | None = None

    def _manifest(self) -> dict:
        contracts = self.quality.matching_contracts(self.source.source, self.source.dataset)
        if not contracts:
            raise ValueError("Monitor requires at least one matching consumer contract")
        return {
            "format": 1,
            "source": self.source.source,
            "dataset": self.source.dataset,
            "connector": self.source.configuration(),
            "contracts": sorted(
                [
                    {
                        "name": c.name,
                        "version": c.version,
                        "rules": sorted((r.rule_id, r.severity) for r in c.rules),
                        **({"key": c.key, "mode": "stateful-v1"} if c.key is not None else {}),
                        **(
                            {"partition_by": c.partition_by, "delivery": asdict(c.delivery)}
                            if c.partition_by is not None
                            else {}
                        ),
                    }
                    for c in contracts
                ],
                key=lambda c: c["name"],
            ),
        }

    def __enter__(self) -> Monitor:
        if self._opened:
            raise RuntimeError("Monitor is already open")
        self._configuration = deepcopy(self._manifest())
        self.store.bind_stream(self.stream_id, self._configuration)
        try:
            self.source.open()
        except BaseException:
            self.source.close()
            raise
        self._opened = True
        return self

    def __exit__(self, *args: object) -> None:
        self._opened = False
        self.source.close()

    def poll_once(self, *, stop: Event | None = None) -> PollSummary:
        if not self._opened:
            with self:
                return self.poll_once(stop=stop)
        if self._manifest() != self._configuration:
            raise StreamConfigurationError("Source/contracts changed during monitoring")
        checkpoint = self.store.checkpoint(self.stream_id)
        summary = PollSummary()
        iterator = iter(self.source.poll(checkpoint.position))
        try:
            while stop is None or not stop.is_set():
                try:
                    delivery = next(iterator)
                except StopIteration:
                    break
                event = delivery.event
                results = ()
                if event is not None:
                    if (event.source, event.dataset) != (self.source.source, self.source.dataset):
                        raise ValueError(
                            "Connector event does not match its declared source/dataset"
                        )
                checkpoint, results = self.quality.process_delivery(
                    delivery,
                    store=self.store,
                    stream_id=self.stream_id,
                    expected_revision=checkpoint.revision,
                )
                summary.deliveries += 1
                summary.records += event is not None
                summary.results += len(results)
                summary.failed += sum(result.status == "failed" for result in results)
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()
        return summary

    def watch(
        self,
        *,
        poll_interval: float = 5.0,
        stop: Event | None = None,
        max_polls: int | None = None,
        on_poll: Callable[[PollSummary], None] | None = None,
    ) -> None:
        """Block until stopped, interrupted, max_polls reached, or an error occurs.

        Stop is checked between records and interrupts idle waits. In-flight I/O
        uses the source/driver's own timeouts. on_poll runs after durable commits.
        """
        if (
            isinstance(poll_interval, bool)
            or not math.isfinite(poll_interval)
            or poll_interval <= 0
        ):
            raise ValueError("poll_interval must be finite and positive")
        if max_polls is not None and (
            isinstance(max_polls, bool) or not isinstance(max_polls, int) or max_polls <= 0
        ):
            raise ValueError("max_polls must be a positive integer")
        stop = stop if stop is not None else Event()
        if stop.is_set():
            return
        with self:
            polls = 0
            while not stop.is_set():
                summary = self.poll_once(stop=stop)
                polls += 1
                if on_poll is not None:
                    on_poll(summary)
                if max_polls is not None and polls >= max_polls:
                    break
                stop.wait(poll_interval)
