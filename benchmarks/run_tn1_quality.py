"""TN1: Retrieval quality & temporal filtering benchmark (4 modes x Arch A & Arch B)."""

from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np

from benchmarks.metrics import expired_return_rate, mrr_at_k, recall_at_k
from config import get_settings
from pipeline.embedder import Embedder
from serving.arch_a_retriever import ArchARetriever
from serving.arch_b_retriever import ArchBRetriever
from serving.models import SearchMode

# Exact 4-config TN1 matrix from plan/02_ke_hoach_va_thuc_nghiem.md:
# (1) BM25 only (no temporal), (2) Vector only (no temporal),
# (3) Hybrid RRF without temporal filter, (4) Hybrid RRF WITH temporal filter
TN1_CONFIGS: tuple[tuple[str, SearchMode, bool], ...] = (
    ("bm25", SearchMode.BM25, False),
    ("vector", SearchMode.VECTOR, False),
    ("hybrid_no_temporal", SearchMode.HYBRID_NO_TEMPORAL, False),
    ("hybrid_temporal", SearchMode.HYBRID_TEMPORAL, True),
)


def _plot_tn1(summary: dict[str, Any], out_path: Path) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    labels = [c[0] for c in TN1_CONFIGS]
    x = np.arange(len(labels))
    w = 0.35

    r5_a = [summary["results"]["arch_a"][m]["recall_at_5"] for m in labels]
    r5_b = [summary["results"]["arch_b"][m]["recall_at_5"] for m in labels]
    axes[0].bar(x - w / 2, r5_a, w, label="Arch A (PostgreSQL)")
    axes[0].bar(x + w / 2, r5_b, w, label="Arch B (Polyglot)")
    axes[0].set_title(f"TN1: Recall@5 (n={summary['question_count']} real queries)")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(labels, rotation=15, ha="right")
    axes[0].set_ylim(0, 1.05)
    axes[0].legend()
    axes[0].grid(axis="y", alpha=0.3)

    exp_a = [summary["results"]["arch_a"][m]["expired_return_rate_pct"] for m in labels]
    exp_b = [summary["results"]["arch_b"][m]["expired_return_rate_pct"] for m in labels]
    axes[1].bar(x - w / 2, exp_a, w, label="Arch A (PostgreSQL)")
    axes[1].bar(x + w / 2, exp_b, w, label="Arch B (Polyglot)")
    axes[1].set_title("TN1: Expired Clause Return Rate (%) — Lower is Better")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(labels, rotation=15, ha="right")
    axes[1].legend()
    axes[1].grid(axis="y", alpha=0.3)

    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


async def run_tn1() -> dict[str, Any]:
    cfg = get_settings()
    embedder = Embedder(
        model_name=cfg.embedding_model,
        embedding_dim=cfg.embedding_dim,
        backend=cfg.embedding_backend,
        batch_size=cfg.embedding_batch_size,
    )
    if embedder.is_mock:
        raise RuntimeError("TN1 refuses to run with EMBEDDING_BACKEND=mock. Use a real model!")

    eval_path = cfg.results_dir / "verified_eval_set.json"
    if not eval_path.exists():
        raise FileNotFoundError(
            f"Missing {eval_path}. Run `uv run python benchmarks/build_and_verify_eval.py` first."
        )
    eval_data = json.loads(eval_path.read_text(encoding="utf-8"))
    questions = eval_data["questions"]
    if not questions:
        raise RuntimeError("verified_eval_set.json contains 0 verified questions.")

    # Pre-encode all query embeddings once so Arch A and Arch B receive identical vectors
    q_embeddings = [embedder.embed_query(q["query"]) for q in questions]

    arch_a = ArchARetriever(dsn=cfg.postgres_dsn, rrf_k=cfg.rrf_k)
    arch_b = ArchBRetriever(
        pg_dsn=cfg.postgres_dsn,
        opensearch_url=cfg.opensearch_url,
        opensearch_index=cfg.opensearch_index,
        qdrant_url=cfg.qdrant_url,
        qdrant_collection=cfg.qdrant_collection,
        rrf_k=cfg.rrf_k,
    )

    results: dict[str, dict[str, Any]] = {"arch_a": {}, "arch_b": {}}
    temporal_subset_results: dict[str, dict[str, Any]] = {"arch_a": {}, "arch_b": {}}
    temporal_count = sum(1 for q in questions if q.get("category") == "temporal_amended")

    try:
        for arch_name, retriever in (("arch_a", arch_a), ("arch_b", arch_b)):
            for label, mode, use_temporal in TN1_CONFIGS:
                r5_list, r10_list, mrr_list, exp_list = [], [], [], []
                doc_r5_list = []
                t_r5, t_mrr, t_exp = [], [], []
                for q, q_vec in zip(questions, q_embeddings):
                    as_of = date.fromisoformat(q["as_of_date"])
                    resp = await retriever.search(
                        query=q["query"],
                        as_of_date=as_of,
                        mode=mode,
                        top_k=10,
                        query_embedding=q_vec if mode != SearchMode.BM25 else None,
                        temporal_filter=use_temporal,
                    )
                    retrieved_unit_ids = [h.unit_id for h in resp.hits]
                    retrieved_docs = {h.doc_number for h in resp.hits[:5]}
                    expected_docs = set(q.get("expected_doc_numbers", []))
                    rel_units = set(q["relevant_unit_ids"])

                    r5 = recall_at_k(retrieved_unit_ids, rel_units, 5)
                    r10 = recall_at_k(retrieved_unit_ids, rel_units, 10)
                    mrr = mrr_at_k(retrieved_unit_ids, rel_units, 10)
                    exp = expired_return_rate([h.model_dump() for h in resp.hits], as_of)
                    doc_hit = 1.0 if (expected_docs and (retrieved_docs & expected_docs)) else 0.0

                    r5_list.append(r5)
                    r10_list.append(r10)
                    mrr_list.append(mrr)
                    exp_list.append(exp)
                    doc_r5_list.append(doc_hit)
                    if q.get("category") == "temporal_amended":
                        t_r5.append(r5)
                        t_mrr.append(mrr)
                        t_exp.append(exp)

                results[arch_name][label] = {
                    "recall_at_5": round(float(np.mean(r5_list)), 4),
                    "recall_at_10": round(float(np.mean(r10_list)), 4),
                    "mrr_at_10": round(float(np.mean(mrr_list)), 4),
                    "doc_hit_at_5": round(float(np.mean(doc_r5_list)), 4),
                    "expired_return_rate_pct": round(float(np.mean(exp_list)), 2),
                }
                if t_r5:
                    temporal_subset_results[arch_name][label] = {
                        "recall_at_5": round(float(np.mean(t_r5)), 4),
                        "mrr_at_10": round(float(np.mean(t_mrr)), 4),
                        "expired_return_rate_pct": round(float(np.mean(t_exp)), 2),
                    }
    finally:
        await arch_b.aclose()
        arch_a.close()

    summary = {
        "benchmark": "TN1_quality_and_temporal_filtering",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "is_mock": False,
        "embedding_model": cfg.embedding_model,
        "question_count": len(questions),
        "temporal_amended_count": temporal_count,
        "results": results,
        "temporal_amended_subset": temporal_subset_results,
    }
    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    out_json = cfg.results_dir / "tn1_quality.json"
    out_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    _plot_tn1(summary, cfg.results_dir / "tn1_quality.png")
    print(f"Saved TN1 results -> {out_json}")
    return summary


if __name__ == "__main__":
    asyncio.run(run_tn1())
