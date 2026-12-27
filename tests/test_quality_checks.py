"""Offline unit tests for all 5 data quality checks."""

from __future__ import annotations

import math
import unicodedata
from datetime import date

from pipeline.embedder import Embedder
from pipeline.quality_checks import (
    check_content_and_embedding_validity,
    check_missing_effective_dates,
    check_overlapping_valid_periods,
    check_polyglot_sync_parity,
    check_tree_integrity,
)


def test_missing_effective_dates():
    ok = check_missing_effective_dates([{"doc_number": "1", "effective_date": date(2024, 1, 1), "effective_date_source": "metadata"}])
    assert ok.passed is True
    bad = check_missing_effective_dates([{"doc_number": "2", "effective_date": None, "effective_date_source": "missing"}])
    assert bad.passed is False


def test_overlapping_valid_periods():
    # Adjacent half-open [2024-01-01, 2024-07-01) and [2024-07-01, None) do NOT overlap
    adj = [
        {"unit_id": 1, "version_id": 1, "valid_from": "2024-01-01", "valid_to": "2024-07-01"},
        {"unit_id": 1, "version_id": 2, "valid_from": "2024-07-01", "valid_to": None},
    ]
    assert check_overlapping_valid_periods(adj).passed is True

    # Overlapping periods MUST fail
    ov = [
        {"unit_id": 1, "version_id": 1, "valid_from": "2024-01-01", "valid_to": "2024-08-01"},
        {"unit_id": 1, "version_id": 2, "valid_from": "2024-07-01", "valid_to": None},
    ]
    res = check_overlapping_valid_periods(ov)
    assert res.passed is False
    assert res.metrics["overlap_count"] == 1


def test_tree_integrity():
    good = [
        {"doc_id": 1, "unit_code": "dieu_1", "parent_code": None, "depth": 0},
        {"doc_id": 1, "unit_code": "dieu_1_khoan_1", "parent_code": "dieu_1", "depth": 1},
    ]
    assert check_tree_integrity(good).passed is True

    bad = [
        {"doc_id": 1, "unit_code": "dieu_1_khoan_1", "parent_code": "missing_dieu", "depth": 1},
        {"doc_id": 1, "unit_code": "dieu_2", "parent_code": None, "depth": 2},
        {"doc_id": 1, "unit_code": "dieu_2_khoan_1", "parent_code": "dieu_2", "depth": 1},
    ]
    res = check_tree_integrity(bad)
    assert res.passed is False
    assert res.metrics["orphan_count"] == 1
    assert res.metrics["bad_depth_count"] == 1


def test_content_and_embedding_validity():
    mock_emb = Embedder(backend="mock", embedding_dim=16).embed_query("test")
    good = [{"content_text": "Thuế GTGT 8%", "embedding": mock_emb}]
    assert check_content_and_embedding_validity(good, expected_dim=16).passed is True

    nfd_text = unicodedata.normalize("NFD", "Thuế")
    bad = [
        {"content_text": "   ", "embedding": mock_emb},
        {"content_text": nfd_text, "embedding": [math.nan] * 16},
    ]
    res = check_content_and_embedding_validity(bad, expected_dim=16)
    assert res.passed is False
    assert res.metrics["empty_text"] == 1
    assert res.metrics["non_nfc"] == 1
    assert res.metrics["bad_embedding"] == 1


def test_polyglot_sync_parity():
    assert check_polyglot_sync_parity(100, 100, 100).passed is True
    bad = check_polyglot_sync_parity(100, 100, 95)
    assert bad.passed is False
    assert bad.metrics["qd_diff"] == -5
