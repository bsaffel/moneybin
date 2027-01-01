"""Save the usage counters to ``app.metrics``.

Each flush appends one row per metric and label combination, holding what this
process recorded. ``moneybin stats`` adds the rows up.
"""

import json
import logging
import math
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from typing import Any, Protocol

from prometheus_client import CollectorRegistry

from moneybin.tables import METRICS


class _DBExecutor(Protocol):
    """Minimal interface for database access in metrics persistence."""

    def execute(self, query: str, params: list[Any] | None = None) -> Any: ...  # noqa: E704  # protocol stub

    def executemany(self, query: str, params: list[list[Any]]) -> Any: ...  # noqa: E704  # protocol stub

    def transaction(self) -> AbstractContextManager[None]: ...  # noqa: E704  # protocol stub


logger = logging.getLogger(__name__)


def flush_to_duckdb(
    db: _DBExecutor,
    *,
    registry: CollectorRegistry | None = None,
) -> None:
    """Serialize all metrics from the prometheus registry to app.metrics.

    Each metric+label combination becomes one row with a snapshot timestamp.

    Args:
        db: Database instance with an ``execute()`` method.
        registry: Prometheus registry to read from. Defaults to the
            global REGISTRY.
    """
    from prometheus_client import REGISTRY

    reg = registry or REGISTRY
    now = datetime.now(tz=UTC)

    rows: list[list[object]] = []
    for metric in reg.collect():
        # Skip internal prometheus metrics
        if metric.name.startswith(("python_", "process_")):
            continue

        for sample in metric.samples:
            if math.isnan(sample.value):  # a gauge nothing has set
                continue
            name = sample.name
            labels = sample.labels

            # Determine metric type from the sample name suffix
            if name.endswith("_total"):
                metric_type = "counter"
                base_name = name[: -len("_total")]
            elif name.endswith("_bucket"):
                continue
            elif name.endswith("_count"):
                continue
            elif name.endswith("_sum"):
                metric_type = "histogram"
                base_name = name[: -len("_sum")]
            elif name.endswith("_created"):
                continue
            else:
                metric_type = "gauge"
                base_name = name

            # For histograms, gather bucket data
            bucket_bounds = None
            bucket_counts = None

            if metric_type == "histogram":
                bounds: list[float] = []
                counts: list[int] = []
                base_labels = {k: v for k, v in labels.items() if k != "le"}
                for s in metric.samples:
                    if s.name == f"{base_name}_bucket":
                        s_labels = {k: v for k, v in s.labels.items() if k != "le"}
                        if s_labels == base_labels:
                            le = s.labels.get("le", "")
                            if le != "+Inf":
                                bounds.append(float(le))
                                counts.append(int(s.value))
                if bounds:
                    bucket_bounds = bounds
                    bucket_counts = counts

            labels_json = json.dumps(labels) if labels else "{}"
            rows.append([
                base_name,
                metric_type,
                labels_json,
                sample.value,
                bucket_bounds,
                bucket_counts,
                now,
            ])

    if not rows:
        logger.debug("No metrics to flush")
        return

    try:
        with db.transaction():
            db.executemany(
                f"""
                INSERT INTO {METRICS.full_name}
                    (metric_name, metric_type, labels, value,
                     bucket_bounds, bucket_counts, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,  # noqa: S608  # METRICS is a TableRef constant, values parameterized
                rows,
            )
    except Exception:  # best-effort flush; DB may be unavailable
        logger.debug("Failed to flush metrics batch", exc_info=True)
        return

    logger.debug(f"Flushed {len(rows)} metric rows to app.metrics")
