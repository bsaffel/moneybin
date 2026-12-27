"""Transaction-aware Prometheus observation buffering."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

Outcome = Literal["commit", "rollback"]
# "either" is for a measurement that counts however the work ends.
ObservationDisposition = Literal["commit", "rollback", "either"]


@dataclass(frozen=True)
class _Observation:
    """One metric mutation."""

    kind: Literal["counter", "observe"]
    metric: Any
    value: float
    labels: dict[str, str]
    disposition: ObservationDisposition

    def apply(self) -> None:
        """Record this mutation on its metric."""
        child = self.metric.labels(**self.labels) if self.labels else self.metric
        if self.kind == "observe":
            child.observe(self.value)
        elif self.value == 1:
            child.inc()
        else:
            child.inc(self.value)


@dataclass
class MetricObservations:
    """Where a piece of work records its metrics.

    The code that starts the work picks one of three endings: flush once its
    transaction commits or rolls back, never flush (a preview counts nothing), or
    pass ``RECORD_NOW`` when no transaction outlives the work.
    """

    live: bool = False
    _items: list[_Observation] = field(default_factory=list)
    _callbacks: list[Callable[[], None]] = field(default_factory=list)

    def counter(
        self,
        metric: Any,
        *,
        labels: dict[str, str],
        amount: float = 1,
        disposition: ObservationDisposition = "commit",
    ) -> None:
        """Record a counter increment."""
        self._add(_Observation("counter", metric, amount, labels, disposition))

    def observe(
        self,
        metric: Any,
        value: float,
        *,
        labels: dict[str, str],
        disposition: ObservationDisposition = "commit",
    ) -> None:
        """Record a histogram observation."""
        self._add(_Observation("observe", metric, value, labels, disposition))

    def callback(self, callback: Callable[[], None]) -> None:
        """Run a metric refresh that must query committed database state."""
        if self.live:
            callback()
        else:
            self._callbacks.append(callback)

    def _add(self, item: _Observation) -> None:
        if self.live:
            item.apply()
        else:
            self._items.append(item)

    def flush(self, outcome: Outcome = "commit") -> None:
        """Apply what the outcome calls for and discard the rest."""
        items, self._items = self._items, []
        callbacks, self._callbacks = self._callbacks, []
        for item in items:
            if item.disposition in (outcome, "either"):
                item.apply()
        if outcome == "commit":
            for callback in callbacks:
                callback()


# Holds nothing between calls, so every caller can share it.
RECORD_NOW = MetricObservations(live=True)
