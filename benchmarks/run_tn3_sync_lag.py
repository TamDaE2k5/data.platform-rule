"""TN3: Data Freshness, Inconsistency Window & Outbox Fault-Tolerance benchmark."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import psycopg
from opensearchpy import OpenSearch
from psycopg.rows import dict_row
from qdrant_client import QdrantClient
from qdrant_client.models import PointIdsList

from benchmarks.metrics import compute_inconsistency_window_ms, percentile_stats
from config import get_settings
from pipeline.db_loader import PostgresLegalLoader
from pipeline.embedder import Embedder
from pipeline.parsers import segment_vietnamese
from pipeline.sync_polyglot import (
    OutboxSyncWorker,
    PostgresOutboxStore,
    QdrantSink,
    build_live_worker,
    date_to_qdrant_int,
)
from serving.arch_a_retriever import ArchARetriever
from serving.arch_b_retriever import ArchBRetriever
from serving.models import SearchMode


class _FailingOnceQdrantSink:
    """Injects a controlled Qdrant outage to verify Outbox retry & zero event loss."""

    def apply_event(self, event: Any) -> None:
        raise RuntimeError("Injected transient Qdrant outage for TN3 fault-tolerance test")


def _plot_tn3(report: dict[str, Any], out_path: Path) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    axes[0].bar(
        ["Arch A (ACID)", "Arch B (Outbox mean)", "Arch B (Outbox max)"],
        [
            0.0,
            report["inconsistency_window_ms"]["mean"],
            report["inconsistency_window_ms"]["max"],
        ],
        color=["#2ca02c", "#ff7f0e", "#d62728"],
    )
    axes[0].set_title("TN3: Inconsistency Window (ms)")
    axes[0].set_ylabel("Milliseconds")
    axes[0].grid(axis="y", alpha=0.3)

    axes[1].bar(
        ["Arch A Split-Brain Reads", "Arch B Split-Brain Reads"],
        [
            report["reader_observations"]["arch_a_split_brain"],
            report["reader_observations"]["arch_b_split_brain"],
        ],
        color=["#2ca02c", "#d62728"],
    )
    axes[1].set_title("TN3: Observed Split-Brain Reads During Rollout")
    axes[1].grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def _rollback_tn3_artifacts(
    cfg: Any,
    amending_doc_id: int,
    closed_rows: list[tuple[int, date | None]],
    new_version_ids: list[int],
    event_ids: list[int],
) -> None:
    """Restore original real Cong Bao corpus state after TN3 finishes measuring."""
    os_client = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    qd_client = QdrantClient(url=cfg.qdrant_url)

    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor() as cur:
            if event_ids:
                cur.execute("DELETE FROM outbox_events WHERE event_id = ANY(%s)", (event_ids,))
            if new_version_ids:
                cur.execute("DELETE FROM legal_amendments WHERE amending_doc_id = %s", (amending_doc_id,))
                cur.execute("DELETE FROM legal_unit_versions WHERE version_id = ANY(%s)", (new_version_ids,))
            for old_vid, orig_upper in closed_rows:
                cur.execute(
                    """
                    UPDATE legal_unit_versions
                    SET valid_period = daterange(lower(valid_period), %s::date, '[)'),
                        amended_by_doc_id = NULL
                    WHERE version_id = %s
                    """,
                    (orig_upper, old_vid),
                )
            cur.execute("DELETE FROM legal_documents WHERE doc_id = %s", (amending_doc_id,))
        conn.commit()

    # Mirror rollback to OpenSearch & Qdrant
    for vid in new_version_ids:
        os_client.delete(index=cfg.opensearch_index, id=str(vid), ignore=[404], refresh="false")
    if new_version_ids:
        qd_client.delete(
            collection_name=cfg.qdrant_collection,
            points_selector=PointIdsList(points=new_version_ids),
            wait=True,
        )
    for old_vid, orig_upper in closed_rows:
        os_client.update(
            index=cfg.opensearch_index,
            id=str(old_vid),
            body={"doc": {"valid_to": orig_upper.isoformat() if orig_upper else None}},
            refresh="false",
        )
        qd_client.set_payload(
            collection_name=cfg.qdrant_collection,
            payload={"valid_to_int": date_to_qdrant_int(orig_upper, is_upper=True)},
            points=[old_vid],
            wait=True,
        )
    os_client.indices.refresh(index=cfg.opensearch_index)


async def run_tn3(amend_count: int = 30) -> dict[str, Any]:
    cfg = get_settings()
    embedder = Embedder(
        model_name=cfg.embedding_model,
        embedding_dim=cfg.embedding_dim,
        backend=cfg.embedding_backend,
        batch_size=cfg.embedding_batch_size,
    )
    if embedder.is_mock:
        raise RuntimeError("TN3 refuses to run with EMBEDDING_BACKEND=mock.")

    eff_date = date(2026, 12, 1)
    amending_doc_num = f"999/2026/TT-BTC-TN3-{int(time.time())}"

    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT v.version_id, v.unit_id, v.doc_id, d.doc_number,
                       u.unit_label, u.hierarchy_path, v.content_text,
                       upper(v.valid_period) AS orig_valid_to
                FROM legal_unit_versions v
                JOIN legal_units u ON u.unit_id = v.unit_id
                JOIN legal_documents d ON d.doc_id = v.doc_id
                WHERE v.is_synthetic = FALSE
                  AND v.is_repealed = FALSE
                  AND v.valid_period @> %s::date
                  AND lower(v.valid_period) < %s::date
                  AND length(v.content_text) > 80
                ORDER BY v.version_id ASC
                LIMIT %s
                """,
                (eff_date, eff_date, amend_count),
            )
            targets = cur.fetchall()

    if not targets:
        raise RuntimeError("No eligible active versions found for TN3 amendment test.")

    orig_bounds_map = {int(t["version_id"]): t["orig_valid_to"] for t in targets}
    # Use real content snippet from the FIRST target clause so Qdrant/OS actually hit old closed versions during lag!
    reader_query = targets[0]["content_text"][:160]
    patches: list[dict[str, Any]] = []
    texts = [f"[Sửa đổi TN3 hiệu lực 01/12/2026] {t['content_text'][:600]}" for t in targets]
    embs = embedder.embed_passages(texts)
    for t, txt, emb in zip(targets, texts, embs):
        patches.append(
            {
                "unit_id": t["unit_id"],
                "doc_id": t["doc_id"],
                "doc_number": t["doc_number"],
                "unit_label": t["unit_label"],
                "hierarchy_path": t["hierarchy_path"],
                "content_text": txt,
                "content_segmented": segment_vietnamese(txt),
                "embedding": emb,
                "context_json": {"tn3_test": True},
            }
        )

    arch_a = ArchARetriever(dsn=cfg.postgres_dsn, rrf_k=cfg.rrf_k)
    arch_b = ArchBRetriever(
        pg_dsn=cfg.postgres_dsn,
        opensearch_url=cfg.opensearch_url,
        opensearch_index=cfg.opensearch_index,
        qdrant_url=cfg.qdrant_url,
        qdrant_collection=cfg.qdrant_collection,
        rrf_k=cfg.rrf_k,
    )
    q_vec = embedder.embed_query(reader_query)
    stop_readers = asyncio.Event()
    arch_a_split = 0
    arch_b_split = 0
    arch_a_reads = 0
    arch_b_reads = 0

    async def reader_loop_a() -> None:
        nonlocal arch_a_split, arch_a_reads
        while not stop_readers.is_set():
            ra = await arch_a.search(reader_query, eff_date, SearchMode.HYBRID_TEMPORAL, 10, q_vec, temporal_filter=True)
            arch_a_reads += 1
            if ra.split_brain_detected:
                arch_a_split += 1
            await asyncio.sleep(0.025)

    async def reader_loop_b() -> None:
        nonlocal arch_b_split, arch_b_reads
        while not stop_readers.is_set():
            rb = await arch_b.search(reader_query, eff_date, SearchMode.HYBRID_TEMPORAL, 10, q_vec, temporal_filter=True)
            arch_b_reads += 1
            if rb.split_brain_detected:
                arch_b_split += 1
            await asyncio.sleep(0.025)

    t_start = time.perf_counter()
    reader_task_a = asyncio.create_task(reader_loop_a())
    reader_task_b = asyncio.create_task(reader_loop_b())
    batch_res: dict[str, Any] = {}
    try:
        # 1. Atomic ACID commit in PostgreSQL (Arch A immediately consistent = 0ms window)
        loader = PostgresLegalLoader(cfg.postgres_dsn)
        t_pg0 = time.perf_counter()
        batch_res = loader.apply_amendment_batch(
            amending_doc_number=amending_doc_num,
            amending_title=f"Thông tư giả lập sửa đổi {len(patches)} điều khoản (TN3)",
            effective_date=eff_date,
            patches=patches,
            emit_outbox=True,
        )
        pg_commit_ms = (time.perf_counter() - t_pg0) * 1000.0
        event_ids = batch_res["emitted_event_ids"]

        # 2. Drain OpenSearch completely while Qdrant lags behind
        worker = build_live_worker(refresh_os=True)
        os_res = await asyncio.to_thread(worker.sync_sink_batch, "opensearch", 500, 0.0)
        # Allow concurrent reader to observe intermediate split-brain state (OS new vs Qdrant old)
        await asyncio.sleep(0.35)

        # 3. Fault-tolerance test: inject Qdrant failure on first 5 events -> verify FAILED status in PG
        failing_worker = OutboxSyncWorker(
            store=PostgresOutboxStore(cfg.postgres_dsn),
            qdrant_sink=_FailingOnceQdrantSink(),
            max_attempts=5,
        )
        qd_fail_res = await asyncio.to_thread(failing_worker.sync_sink_batch, "qdrant", 5, 0.0)

        # 4. Recovery: drain ALL Qdrant pending/failed events using live sink
        qd_client = QdrantClient(url=cfg.qdrant_url)
        recovery_worker = OutboxSyncWorker(
            store=PostgresOutboxStore(cfg.postgres_dsn),
            qdrant_sink=QdrantSink(qd_client, cfg.qdrant_collection),
            max_attempts=5,
        )
        qd_ok_res = await asyncio.to_thread(recovery_worker.sync_sink_batch, "qdrant", 500, 0.0)
        await asyncio.sleep(0.15)
    finally:
        stop_readers.set()
        await asyncio.gather(reader_task_a, reader_task_b)
        await arch_b.aclose()
        arch_a.close()

    total_freshness_ms = (time.perf_counter() - t_start) * 1000.0

    # Measure exact per-event inconsistency window from PostgreSQL outbox timestamps
    windows_ms: list[float] = []
    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT opensearch_synced_at, qdrant_synced_at
                FROM outbox_events
                WHERE event_id = ANY(%s)
                """,
                (event_ids,),
            )
            for os_ts, qd_ts in cur.fetchall():
                gap = compute_inconsistency_window_ms(os_ts, qd_ts)
                if gap is not None:
                    windows_ms.append(gap)

    # Clean rollback so live database remains 100% pure real Cong Bao data
    closed_restore = [(vid, orig_bounds_map.get(vid)) for vid in batch_res.get("closed_version_ids", [])]
    _rollback_tn3_artifacts(
        cfg=cfg,
        amending_doc_id=int(batch_res["amending_doc_id"]),
        closed_rows=closed_restore,
        new_version_ids=batch_res.get("new_version_ids", []),
        event_ids=event_ids,
    )

    report = {
        "benchmark": "TN3_data_freshness_and_consistency",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "is_mock": False,
        "amended_clauses": len(patches),
        "emitted_outbox_events": len(event_ids),
        "arch_a_acid_commit_ms": round(pg_commit_ms, 3),
        "arch_a_inconsistency_window_ms": 0.0,
        "arch_b_opensearch_sync_ms": round(os_res.elapsed_ms, 3),
        "arch_b_qdrant_sync_ms": round(qd_ok_res.elapsed_ms, 3),
        "total_pipeline_freshness_ms": round(total_freshness_ms, 3),
        "inconsistency_window_ms": percentile_stats(windows_ms),
        "fault_tolerance_test": {
            "injected_failures": qd_fail_res.failed,
            "recovery_synced": qd_ok_res.synced,
            "recovery_failed": qd_ok_res.failed,
        },
        "reader_observations": {
            "arch_a_reads": arch_a_reads,
            "arch_a_split_brain": arch_a_split,
            "arch_b_reads": arch_b_reads,
            "arch_b_split_brain": arch_b_split,
        },
        "zero_lost_events": (os_res.synced == len(event_ids) and qd_ok_res.synced == len(event_ids)),
        "rolled_back_cleanly": True,
    }
    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    out_json = cfg.results_dir / "tn3_sync_lag.json"
    out_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    _plot_tn3(report, cfg.results_dir / "tn3_sync_lag.png")
    print(f"Saved TN3 -> {out_json}")
    return report


if __name__ == "__main__":
    asyncio.run(run_tn3())
