"""Pure retrieval, temporal accuracy, latency, and consistency metrics (unit-tested offline)."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Mapping, Sequence

import numpy as np

from serving.rrf import is_valid_at


def recall_at_k(
    retrieved_ids: Sequence[Any],
    relevant_ids: set[Any] | Sequence[Any],
    k: int,
) -> float:
    """Fraction of relevant items retrieved in the top-k results."""
    rel = set(relevant_ids)
    if not rel:
        return 0.0
    top = set(retrieved_ids[:k])
    return len(top & rel) / len(rel)


def mrr_at_k(
    retrieved_ids: Sequence[Any],
    relevant_ids: set[Any] | Sequence[Any],
    k: int = 10,
) -> float:
    """Mean Reciprocal Rank contribution (1 / rank of first relevant hit inside top-k)."""
    rel = set(relevant_ids)
    if not rel:
        return 0.0
    for rank, item_id in enumerate(retrieved_ids[:k], start=1):
        if item_id in rel:
            return 1.0 / rank
    return 0.0


def expired_return_rate(
    hits: Sequence[Mapping[str, Any]],
    as_of_date: date | str,
) -> float:
    """Percentage [0, 100] of returned hits that are NOT valid at as_of_date (expired or repealed)."""
    if not hits:
        return 0.0
    expired = 0
    for h in hits:
        valid = is_valid_at(
            h.get("valid_from"),
            h.get("valid_to"),
            as_of_date,
            bool(h.get("is_repealed", False)),
        )
        if not valid:
            expired += 1
    return (expired / len(hits)) * 100.0


def percentile_stats(values_ms: Sequence[float]) -> dict[str, float]:
    """Compute latency summary statistics (p50, p95, p99, mean, min, max) in milliseconds."""
    if not values_ms:
        return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "mean": 0.0, "min": 0.0, "max": 0.0}
    arr = np.asarray(values_ms, dtype=np.float64)
    return {
        "count": int(arr.size),
        "p50": round(float(np.percentile(arr, 50)), 3),
        "p95": round(float(np.percentile(arr, 95)), 3),
        "p99": round(float(np.percentile(arr, 99)), 3),
        "mean": round(float(np.mean(arr)), 3),
        "min": round(float(np.min(arr)), 3),
        "max": round(float(np.max(arr)), 3),
    }


def compute_inconsistency_window_ms(
    sink_a_synced_at: datetime | str | None,
    sink_b_synced_at: datetime | str | None,
) -> float | None:
    """Absolute millisecond gap between two downstream sinks acknowledging the same outbox event."""
    if sink_a_synced_at is None or sink_b_synced_at is None:
        return None
    ts_a = datetime.fromisoformat(sink_a_synced_at) if isinstance(sink_a_synced_at, str) else sink_a_synced_at
    ts_b = datetime.fromisoformat(sink_b_synced_at) if isinstance(sink_b_synced_at, str) else sink_b_synced_at
    return round(abs((ts_b - ts_a).total_seconds()) * 1000.0, 3)
