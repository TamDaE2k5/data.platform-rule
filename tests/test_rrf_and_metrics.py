"""Offline unit tests for RRF fusion, temporal half-open boundaries, Qdrant date ints, and metrics."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from benchmarks.metrics import (
    compute_inconsistency_window_ms,
    expired_return_rate,
    mrr_at_k,
    percentile_stats,
    recall_at_k,
)
from pipeline.sync_polyglot import date_to_qdrant_int
from serving.rrf import is_valid_at, reciprocal_rank_fusion


def test_rrf_fusion_formula_and_ordering():
    lex = [10, 20, 30]
    vec = [20, 40, 10]
    fused = reciprocal_rank_fusion(lex, vec, k=60, top_k=4)
    # 20 is rank 2 lex + rank 1 vec -> 1/62 + 1/61
    # 10 is rank 1 lex + rank 3 vec -> 1/61 + 1/63
    assert fused[0].doc_id == 20
    assert fused[1].doc_id == 10
    assert pytest.approx(fused[0].score, rel=1e-9) == (1 / 62 + 1 / 61)
    assert pytest.approx(fused[1].score, rel=1e-9) == (1 / 61 + 1 / 63)


def test_half_open_temporal_boundaries():
    vf = date(2024, 7, 1)
    vt = date(2025, 1, 1)
    assert is_valid_at(vf, vt, date(2024, 6, 30)) is False
    assert is_valid_at(vf, vt, date(2024, 7, 1)) is True   # inclusive lower
    assert is_valid_at(vf, vt, date(2024, 12, 31)) is True
    assert is_valid_at(vf, vt, date(2025, 1, 1)) is False  # exclusive upper
    assert is_valid_at(vf, None, date(2030, 1, 1)) is True
    assert is_valid_at(vf, vt, date(2024, 8, 1), is_repealed=True) is False


def test_date_to_qdrant_int():
    assert date_to_qdrant_int(date(2024, 7, 1)) == 20240701
    assert date_to_qdrant_int(None, is_upper=False) == 19000101
    assert date_to_qdrant_int(None, is_upper=True) == 99991231


def test_retrieval_and_systems_metrics():
    retrieved = [5, 2, 8, 1, 9]
    relevant = {1, 2, 99}
    assert pytest.approx(recall_at_k(retrieved, relevant, k=3)) == 1 / 3
    assert pytest.approx(recall_at_k(retrieved, relevant, k=5)) == 2 / 3
    assert pytest.approx(mrr_at_k(retrieved, relevant, k=10)) == 0.5

    hits = [
        {"valid_from": "2024-07-01", "valid_to": "2025-01-01", "is_repealed": False},
        {"valid_from": "2023-07-01", "valid_to": "2024-01-01", "is_repealed": False},
        {"valid_from": "2024-01-01", "valid_to": None, "is_repealed": True},
        {"valid_from": "2024-01-01", "valid_to": None, "is_repealed": False},
    ]
    assert pytest.approx(expired_return_rate(hits, "2024-08-15")) == 50.0

    stats = percentile_stats([10, 20, 30, 40, 50])
    assert stats["p50"] == 30.0
    assert stats["min"] == 10.0
    assert stats["max"] == 50.0

    t1 = datetime(2026, 12, 27, 10, 0, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 27, 10, 0, 0, 250000, tzinfo=timezone.utc)
    assert pytest.approx(compute_inconsistency_window_ms(t1, t2)) == 250.0
