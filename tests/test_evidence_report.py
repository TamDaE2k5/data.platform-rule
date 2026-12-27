"""Offline tests ensuring generate_evidence_report refuses missing or mocked data."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from benchmarks.generate_evidence_report import generate_report


def test_generate_report_fails_when_missing(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        generate_report(tmp_path)


def test_generate_report_refuses_mock_data(tmp_path: Path):
    for name in ("tn1_quality.json", "tn2_latency_qps.json", "tn3_sync_lag.json", "tn4_resources.json"):
        (tmp_path / name).write_text(json.dumps({"is_mock": True}), encoding="utf-8")
    with pytest.raises(ValueError, match="mock"):
        generate_report(tmp_path)


def test_generate_report_renders_valid_markdown(tmp_path: Path):
    (tmp_path / "tn1_quality.json").write_text(
        json.dumps(
            {
                "is_mock": False,
                "embedding_model": "intfloat/multilingual-e5-small",
                "question_count": 50,
                "results": {
                    "arch_a": {
                        "hybrid_temporal": {
                            "recall_at_5": 0.8,
                            "recall_at_10": 0.9,
                            "mrr_at_10": 0.72,
                            "expired_return_rate_pct": 0.0,
                        }
                    },
                    "arch_b": {
                        "hybrid_temporal": {
                            "recall_at_5": 0.82,
                            "recall_at_10": 0.91,
                            "mrr_at_10": 0.74,
                            "expired_return_rate_pct": 0.0,
                        }
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "tn2_latency_qps.json").write_text(
        json.dumps(
            {
                "is_mock": False,
                "corpus_size": 1000,
                "results": {
                    "arch_a": {"bm25": {"1": {"p50": 5.0, "p95": 9.0, "p99": 12.0, "qps": 120.0, "errors": 0}}},
                    "arch_b": {"bm25": {"1": {"p50": 7.0, "p95": 11.0, "p99": 14.0, "qps": 95.0, "errors": 0}}},
                },
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "tn3_sync_lag.json").write_text(
        json.dumps(
            {
                "is_mock": False,
                "amended_clauses": 30,
                "emitted_outbox_events": 60,
                "arch_a_acid_commit_ms": 18.2,
                "arch_b_opensearch_sync_ms": 120.5,
                "arch_b_qdrant_sync_ms": 210.4,
                "inconsistency_window_ms": {"p50": 250.0, "p95": 310.0, "max": 340.0},
                "reader_observations": {"arch_a_split_brain": 0, "arch_b_split_brain": 4},
                "zero_lost_events": True,
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "tn4_resources.json").write_text(
        json.dumps(
            {
                "is_mock": False,
                "ram_comparison_mb": {"arch_a_postgres_only": 320.0, "arch_b_polyglot_total": 1450.0},
                "storage": {
                    "postgres_mb": {"db_mb": 42.0, "hnsw_mb": 12.0, "gin_mb": 5.0, "gist_mb": 1.0},
                    "opensearch_index_mb": 18.5,
                    "qdrant_collection": {"points_count": 1000},
                },
                "operational_complexity": {
                    "arch_a_containers": 1,
                    "arch_b_containers": 3,
                    "arch_a_sloc": 280,
                    "arch_b_sloc": 620,
                },
            }
        ),
        encoding="utf-8",
    )
    out = generate_report(tmp_path)
    md = out.read_text(encoding="utf-8")
    assert "Báo Cáo Minh Chứng Thực Nghiệm" in md
    assert "0.8000" in md
    assert "250.0" in md
