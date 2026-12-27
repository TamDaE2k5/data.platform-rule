"""End-to-end real ingestion runner: Cong Bao official Search API + RSS + VBPL sitemap -> MinIO -> PG -> OS/Qdrant."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timezone

import psycopg
from opensearchpy import OpenSearch
from psycopg.rows import dict_row
from qdrant_client import QdrantClient

from config import get_settings
from pipeline.crawler import CongBaoCrawler, CongBaoDetailMeta
from pipeline.db_loader import PostgresLegalLoader
from pipeline.domain_filter import CandidateDocument, DomainFilter, normalize_doc_number
from pipeline.embedder import Embedder
from pipeline.parsers import parse_document_bytes
from pipeline.quality_checks import (
    check_content_and_embedding_validity,
    check_missing_effective_dates,
    check_overlapping_valid_periods,
    check_polyglot_sync_parity,
    check_tree_integrity,
)
from pipeline.seed_catalog import (
    CONGBAO_RSS_URL,
    TAX_SEED_DOCUMENTS,
    VBPL_SITEMAP_URL,
)
from pipeline.storage import MinIOBronzeStorage
from pipeline.sync_polyglot import build_live_worker

TOPIC_SEARCH_QUERIES: tuple[str, ...] = (
    "giảm thuế giá trị gia tăng",
    "hóa đơn điện tử",
    "thuế giá trị gia tăng",
    "quản lý thuế",
    "thuế thu nhập doanh nghiệp",
    "thuế thu nhập cá nhân",
    "xử phạt vi phạm hành chính về thuế",
    "hộ kinh doanh thuế",
    "hóa đơn chứng từ",
)


def discover_via_search_and_rss(
    crawler: CongBaoCrawler,
    dfilter: DomainFilter,
    max_docs: int,
) -> tuple[list[CongBaoDetailMeta], dict[str, int]]:
    by_doc_num: dict[str, CongBaoDetailMeta] = {}
    stats = {
        "seed_queries": 0,
        "seed_matched": 0,
        "topic_candidates": 0,
        "rss_accepted": 0,
        "vbpl_sitemap_entries": 0,
    }

    # 1. Exact seed documents via official Cong Bao JSON search API
    for seed in TAX_SEED_DOCUMENTS:
        stats["seed_queries"] += 1
        target_norm = normalize_doc_number(seed.doc_number)
        try:
            hits = crawler.search_documents(seed.doc_number, page=1, page_size=10)
        except Exception as exc:
            print(f"[WARN] Seed search failed for {seed.doc_number}: {exc}")
            continue
        matched = None
        for h in hits:
            if normalize_doc_number(h.doc_number) == target_norm:
                matched = h
                break
        if matched is not None and (matched.docx_url or matched.cdn_pdf_url):
            by_doc_num[target_norm] = matched
            stats["seed_matched"] += 1
            print(f"  [SEED] Found {target_norm} (id={matched.congbao_id}, pdf={bool(matched.cdn_pdf_url)}, docx={bool(matched.docx_url)})")
        else:
            print(f"  [SEED] Not found with downloadable PDF/DOCX: {target_norm}")

    # 2. Topic-bounded discovery via official Cong Bao JSON search API
    for query in TOPIC_SEARCH_QUERIES:
        if len(by_doc_num) >= max_docs:
            break
        for page in (1, 2):
            if len(by_doc_num) >= max_docs:
                break
            try:
                hits = crawler.search_documents(query, page=page, page_size=20)
            except Exception as exc:
                print(f"[WARN] Topic search '{query}' p{page} failed: {exc}")
                break
            if not hits:
                break
            for h in hits:
                norm = normalize_doc_number(h.doc_number)
                if not norm or norm in by_doc_num:
                    continue
                if not (h.docx_url or h.cdn_pdf_url):
                    continue
                dec = dfilter.evaluate(
                    CandidateDocument(
                        doc_number=norm,
                        title=h.title,
                        issuing_body=h.issuing_body,
                    )
                )
                if dec.accepted:
                    by_doc_num[norm] = h
                    stats["topic_candidates"] += 1
                    if len(by_doc_num) >= max_docs:
                        break

    # 3. Live Cong Bao RSS feed check (filtered strictly by DomainFilter)
    try:
        rss_items = crawler.fetch_rss(CONGBAO_RSS_URL)
        for item in rss_items:
            if len(by_doc_num) >= max_docs:
                break
            issuer_hint = "BỘ TÀI CHÍNH" if "btc" in item.link.lower() else "CHÍNH PHỦ"
            dec = dfilter.evaluate(CandidateDocument(title=item.title, issuing_body=issuer_hint))
            if dec.accepted:
                try:
                    meta, _ = crawler.fetch_detail_meta(item.link)
                    norm = normalize_doc_number(meta.doc_number)
                    if norm and norm not in by_doc_num and (meta.docx_url or meta.cdn_pdf_url):
                        by_doc_num[norm] = meta
                        stats["rss_accepted"] += 1
                except Exception:
                    continue
    except Exception as exc:
        print(f"[WARN] RSS check failed: {exc}")

    # 4. Polite VBPL public sitemap.xml check (never calls /api/)
    try:
        sm_entries = crawler.fetch_vbpl_sitemap(VBPL_SITEMAP_URL)
        stats["vbpl_sitemap_entries"] = len(sm_entries)
    except Exception as exc:
        print(f"[WARN] vbpl.vn sitemap check failed: {exc}")

    return list(by_doc_num.values()), stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full Tax & E-Invoicing legal pipeline.")
    parser.add_argument("--max-docs", type=int, default=120)
    args = parser.parse_args()

    cfg = get_settings()
    dfilter = DomainFilter(max_hops=cfg.max_crawl_hops)
    storage = MinIOBronzeStorage(
        endpoint=cfg.minio_endpoint,
        access_key=cfg.minio_root_user,
        secret_key=cfg.minio_root_password,
        bucket=cfg.minio_bucket,
        secure=cfg.minio_secure,
    )
    storage.ensure_bucket()
    embedder = Embedder(
        model_name=cfg.embedding_model,
        embedding_dim=cfg.embedding_dim,
        backend=cfg.embedding_backend,
        batch_size=cfg.embedding_batch_size,
    )
    if embedder.is_mock:
        raise RuntimeError("Ingestion refuses to run with EMBEDDING_BACKEND=mock!")

    loader = PostgresLegalLoader(cfg.postgres_dsn, neo4j_enabled=cfg.neo4j_enabled)
    crawler = CongBaoCrawler(user_agent=cfg.crawl_user_agent, rate_limit_sec=cfg.crawl_rate_limit_sec)

    loaded_docs: list[dict] = []
    errors: list[str] = []
    format_counts: Counter[str] = Counter()
    eff_source_counts: Counter[str] = Counter()

    try:
        candidates, discovery_stats = discover_via_search_and_rss(crawler, dfilter, args.max_docs)
        print(f"Discovered {len(candidates)} candidate documents. stats={discovery_stats}")

        for idx, meta in enumerate(candidates, start=1):
            try:
                dec = dfilter.evaluate(
                    CandidateDocument(
                        doc_number=meta.doc_number,
                        title=meta.title,
                        issuing_body=meta.issuing_body,
                    )
                )
                if not dec.accepted:
                    print(f"  [{idx}/{len(candidates)}] SKIP {meta.doc_number}: {dec.reason}")
                    continue

                artifact = crawler.download_document_artifact(meta, storage)
                if artifact is None:
                    print(f"  [{idx}/{len(candidates)}] NO ARTIFACT {meta.doc_number}")
                    continue

                raw_bytes = storage.get_bytes(artifact.stored.key)
                parsed = parse_document_bytes(
                    data=raw_bytes,
                    file_format=artifact.file_format,
                    meta=asdict(meta),
                    apply_segmentation=True,
                )
                if not parsed.units:
                    print(f"  [{idx}/{len(candidates)}] EMPTY PARSE {meta.doc_number} (fmt={artifact.file_format})")
                    continue

                # Truncate very long single unit texts for CPU speed while preserving key legal text
                texts = [f"{u.hierarchy_path}\n{u.content_text[:1500]}" for u in parsed.units]
                vecs = embedder.embed_passages(texts)

                with psycopg.connect(cfg.postgres_dsn) as conn:
                    art_id = loader.upsert_raw_artifact(
                        conn,
                        source_url=artifact.source_url,
                        congbao_id=meta.congbao_id,
                        file_format=artifact.file_format,
                        stored=artifact.stored,
                        http_status=artifact.http_status,
                    )
                    conn.commit()

                summary = loader.apply_document_transactional(
                    parsed=parsed,
                    embeddings=vecs,
                    artifact_id=art_id,
                    crawl_hop=dec.hop,
                    emit_outbox=True,
                )
                format_counts[artifact.file_format] += 1
                eff_source_counts[parsed.effective_date_source] += 1
                loaded_docs.append(
                    {
                        "doc_number": parsed.doc_number,
                        "effective_date": parsed.effective_date,
                        "effective_date_source": parsed.effective_date_source,
                    }
                )
                print(
                    f"  [{idx}/{len(candidates)}] OK {summary.doc_number} "
                    f"units={summary.units_upserted} new_v={summary.versions_inserted} "
                    f"cits={summary.citations_upserted} amends={summary.amendments_applied} "
                    f"eff={parsed.effective_date}({parsed.effective_date_source}) fmt={artifact.file_format}"
                )
            except Exception as exc:
                msg = f"{meta.doc_number}: {exc}"
                errors.append(msg)
                print(f"  [{idx}/{len(candidates)}] ERROR {msg}")
    finally:
        crawler.close()

    # Drain Architecture B Outbox into OpenSearch & Qdrant
    worker = build_live_worker(refresh_os=True)
    drain_res = worker.drain_all(batch_size=200, max_rounds=500)
    print(f"[SYNC] {drain_res}")

    # Collect comprehensive DB counts & run all 5 data quality checks
    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            pg_docs = cur.execute(
                "SELECT doc_id, doc_number, effective_date, effective_date_source FROM legal_documents ORDER BY doc_id"
            ).fetchall()
            pg_units = cur.execute(
                """
                SELECT u.doc_id, u.unit_code, p.unit_code AS parent_code, u.depth
                FROM legal_units u
                LEFT JOIN legal_units p ON p.unit_id = u.parent_unit_id
                WHERE u.unit_code NOT LIKE 'synth_%'
                """
            ).fetchall()
            pg_versions = cur.execute(
                """
                SELECT v.version_id, v.unit_id, lower(v.valid_period) AS valid_from,
                       upper(v.valid_period) AS valid_to, v.content_text
                FROM legal_unit_versions v
                WHERE v.is_synthetic = FALSE
                """
            ).fetchall()
            pg_closed = int(
                cur.execute(
                    "SELECT COUNT(*) AS c FROM legal_unit_versions WHERE is_synthetic = FALSE AND NOT upper_inf(valid_period)"
                ).fetchone()["c"]
            )
            pg_citations = int(cur.execute("SELECT COUNT(*) AS c FROM legal_citations").fetchone()["c"])
            pg_artifacts = int(cur.execute("SELECT COUNT(*) AS c FROM raw_artifacts").fetchone()["c"])

    pg_cnt = len(pg_versions)
    os_c = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    os_c.indices.refresh(index=cfg.opensearch_index)
    os_cnt = int(os_c.count(index=cfg.opensearch_index, body={"query": {"term": {"is_synthetic": False}}})["count"])
    qd_c = QdrantClient(url=cfg.qdrant_url)
    qd_cnt = int(qd_c.count(collection_name=cfg.qdrant_collection, exact=True).count)

    checks = [
        check_missing_effective_dates(pg_docs),
        check_overlapping_valid_periods(pg_versions),
        check_tree_integrity(pg_units),
        check_content_and_embedding_validity(pg_versions, expected_dim=cfg.embedding_dim),
        check_polyglot_sync_parity(pg_cnt, os_cnt, qd_cnt),
    ]
    for chk in checks:
        print(f"[DQ] {chk.name}: passed={chk.passed} | {chk.summary}")

    summary_payload = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "is_mock": False,
        "embedding_model": cfg.embedding_model,
        "discovery_stats": discovery_stats,
        "counts": {
            "documents": len(pg_docs),
            "units": len(pg_units),
            "unit_versions_postgres": pg_cnt,
            "unit_versions_closed_historical": pg_closed,
            "unit_versions_opensearch": os_cnt,
            "unit_versions_qdrant": qd_cnt,
            "citations": pg_citations,
            "raw_artifacts_minio": pg_artifacts,
            "errors": len(errors),
        },
        "file_formats": dict(format_counts),
        "effective_date_sources": dict(eff_source_counts),
        "doc_numbers": [d["doc_number"] for d in pg_docs],
        "outbox_drain": {k: asdict(v) for k, v in drain_res.items()},
        "quality_checks": {c.name: {"passed": c.passed, "summary": c.summary, "metrics": c.metrics} for c in checks},
        "error_sample": errors[:15],
    }
    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    out_path = cfg.results_dir / "ingestion_summary.json"
    out_path.write_text(json.dumps(summary_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Saved ingestion summary -> {out_path}")


if __name__ == "__main__":
    main()
