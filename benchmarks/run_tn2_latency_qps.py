"""TN2: Latency (p50/p95/p99) & QPS benchmark — Architecture A vs Architecture B + EXPLAIN ANALYZE."""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
import psycopg

from benchmarks.metrics import percentile_stats
from config import PROJECT_ROOT, get_settings
from pipeline.embedder import Embedder
from serving.arch_a_retriever import ArchARetriever
from serving.arch_b_retriever import ArchBRetriever
from serving.models import SearchMode

# TN2 workloads: keyword search (no temporal), vector+temporal, hybrid RRF+temporal
WORKLOADS: tuple[tuple[SearchMode, bool], ...] = (
    (SearchMode.BM25, False),
    (SearchMode.VECTOR, True),
    (SearchMode.HYBRID_TEMPORAL, True),
)


async def _run_concurrent_workload(
    retriever: Any,
    queries: list[tuple[str, date, list[float]]],
    mode: SearchMode,
    use_temporal: bool,
    concurrency: int,
    total_requests: int,
    include_synthetic: bool,
) -> dict[str, Any]:
    sem = asyncio.Semaphore(concurrency)
    latencies: list[float] = []
    errors = 0

    async def _one(idx: int) -> None:
        nonlocal errors
        q_text, as_of, q_vec = queries[idx % len(queries)]
        async with sem:
            t0 = time.perf_counter()
            try:
                await retriever.search(
                    query=q_text,
                    as_of_date=as_of,
                    mode=mode,
                    top_k=10,
                    query_embedding=q_vec if mode != SearchMode.BM25 else None,
                    include_synthetic=include_synthetic,
                    temporal_filter=use_temporal,
                )
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1

    # Warmup
    for i in range(min(3, len(queries))):
        await _one(i)
    latencies.clear()
    errors = 0

    t_wall = time.perf_counter()
    await asyncio.gather(*[_one(i) for i in range(total_requests)])
    wall_sec = max(time.perf_counter() - t_wall, 1e-6)
    stats = percentile_stats(latencies)
    stats["qps"] = round(len(latencies) / wall_sec, 2)
    stats["errors"] = errors
    stats["wall_sec"] = round(wall_sec, 3)
    return stats


def _plot_tn2(report: dict[str, Any], out_path: Path) -> None:
    conc_list = report["concurrencies"]
    fig, axes = plt.subplots(1, len(WORKLOADS), figsize=(15, 4.6))
    for ax, (mode, _) in zip(axes, WORKLOADS):
        m = mode.value
        p95_a = [report["results"]["arch_a"][m][str(c)]["p95"] for c in conc_list]
        p95_b = [report["results"]["arch_b"][m][str(c)]["p95"] for c in conc_list]
        x = np.arange(len(conc_list))
        w = 0.35
        ax.bar(x - w / 2, p95_a, w, label="Arch A (PostgreSQL)")
        ax.bar(x + w / 2, p95_b, w, label="Arch B (Polyglot)")
        ax.set_title(f"{m} — p95 Latency (ms)\n(corpus={report['corpus_size']:,})")
        ax.set_xticks(x)
        ax.set_xticklabels([f"c={c}" for c in conc_list])
        ax.legend()
        ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


async def run_tn2(
    concurrencies: list[int],
    requests_per_level: int,
    label: str,
    include_synthetic: bool,
) -> dict[str, Any]:
    cfg = get_settings()
    embedder = Embedder(
        model_name=cfg.embedding_model,
        embedding_dim=cfg.embedding_dim,
        backend=cfg.embedding_backend,
        batch_size=cfg.embedding_batch_size,
    )
    if embedder.is_mock:
        raise RuntimeError("TN2 refuses to run with EMBEDDING_BACKEND=mock.")

    with psycopg.connect(cfg.postgres_dsn) as conn:
        if include_synthetic:
            corpus_size = int(conn.execute("SELECT COUNT(*) FROM legal_unit_versions").fetchone()[0])
        else:
            corpus_size = int(
                conn.execute("SELECT COUNT(*) FROM legal_unit_versions WHERE is_synthetic = FALSE").fetchone()[0]
            )

    eval_path = PROJECT_ROOT / "benchmarks" / "eval_questions.json"
    raw_qs = json.loads(eval_path.read_text(encoding="utf-8"))[:20]
    queries = [
        (q["query"], date.fromisoformat(q["as_of_date"]), embedder.embed_query(q["query"]))
        for q in raw_qs
    ]

    arch_a = ArchARetriever(dsn=cfg.postgres_dsn, rrf_k=cfg.rrf_k)
    arch_b = ArchBRetriever(
        pg_dsn=cfg.postgres_dsn,
        opensearch_url=cfg.opensearch_url,
        opensearch_index=cfg.opensearch_index,
        qdrant_url=cfg.qdrant_url,
        qdrant_collection=cfg.qdrant_collection,
        rrf_k=cfg.rrf_k,
    )

    results: dict[str, dict[str, dict[str, Any]]] = {"arch_a": {}, "arch_b": {}}
    explain_sections: list[str] = []
    try:
        for mode, use_temporal in WORKLOADS:
            results["arch_a"][mode.value] = {}
            results["arch_b"][mode.value] = {}
            # Capture real EXPLAIN ANALYZE plan once per workload for Arch A
            q0_text, q0_date, q0_vec = queries[0]
            plan = arch_a.explain_query(
                q0_text,
                q0_date,
                mode=mode,
                top_k=10,
                query_embedding=q0_vec if mode != SearchMode.BM25 else None,
                include_synthetic=include_synthetic,
                temporal_filter=use_temporal,
            )
            explain_sections.append(f"=== {label} | {mode.value} (corpus={corpus_size}) ===\n{plan}\n")

            for conc in concurrencies:
                total_req = max(requests_per_level, conc * 2)
                results["arch_a"][mode.value][str(conc)] = await _run_concurrent_workload(
                    arch_a, queries, mode, use_temporal, conc, total_req, include_synthetic
                )
                results["arch_b"][mode.value][str(conc)] = await _run_concurrent_workload(
                    arch_b, queries, mode, use_temporal, conc, total_req, include_synthetic
                )
    finally:
        await arch_b.aclose()
        arch_a.close()

    report = {
        "benchmark": "TN2_latency_qps",
        "label": label,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "is_mock": False,
        "corpus_size": corpus_size,
        "include_synthetic": include_synthetic,
        "concurrencies": concurrencies,
        "results": results,
    }
    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    out_json = cfg.results_dir / ("tn2_latency_qps.json" if label == "base" else f"tn2_latency_qps_{label}.json")
    out_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    explain_path = cfg.results_dir / "tn2_explain_plans.txt"
    with explain_path.open("a", encoding="utf-8") as fh:
        fh.write("\n".join(explain_sections))

    _plot_tn2(
        report,
        cfg.results_dir / ("tn2_latency_qps.png" if label == "base" else f"tn2_latency_qps_{label}.png"),
    )
    print(f"Saved TN2 ({label}) -> {out_json}")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Run TN2 Latency & QPS benchmark.")
    parser.add_argument("--concurrencies", default="1,10,50")
    parser.add_argument("--requests", type=int, default=60)
    parser.add_argument("--label", default="base")
    parser.add_argument("--include-synthetic", action="store_true")
    args = parser.parse_args()
    concs = [int(x.strip()) for x in args.concurrencies.split(",") if x.strip()]
    asyncio.run(run_tn2(concs, args.requests, args.label, args.include_synthetic))


if __name__ == "__main__":
    main()
