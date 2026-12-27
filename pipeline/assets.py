"""Dagster Software-Defined Assets and Asset Checks for the Legal Data Platform."""

from dataclasses import asdict
from typing import Any

from dagster import AssetCheckResult, Config, asset, asset_check

from config import get_settings
from pipeline.crawler import CongBaoCrawler
from pipeline.db_loader import PostgresLegalLoader
from pipeline.embedder import Embedder
from pipeline.parsers import parse_document_bytes
from pipeline.quality_checks import (
    check_content_and_embedding_validity,
    check_missing_effective_dates,
    check_polyglot_sync_parity,
    check_tree_integrity,
)
from pipeline.storage import MinIOBronzeStorage
from pipeline.sync_polyglot import build_live_worker


class DiscoveryConfig(Config):
    urls: list[str] = []
    max_docs: int = 50


@asset(group_name="bronze", description="Candidate Cong Bao detail URLs inside Tax & E-Invoicing domain.")
def discovered_candidates(config: DiscoveryConfig) -> list[str]:
    return config.urls[: config.max_docs]


@asset(group_name="bronze", description="Downloads raw DOCX/PDF artifacts into MinIO with SHA-256.")
def bronze_documents(discovered_candidates: list[str]) -> list[dict[str, Any]]:
    cfg = get_settings()
    storage = MinIOBronzeStorage(
        endpoint=cfg.minio_endpoint,
        access_key=cfg.minio_root_user,
        secret_key=cfg.minio_root_password,
        bucket=cfg.minio_bucket,
        secure=cfg.minio_secure,
    )
    crawler = CongBaoCrawler(user_agent=cfg.crawl_user_agent, rate_limit_sec=cfg.crawl_rate_limit_sec)
    results: list[dict[str, Any]] = []
    try:
        for url in discovered_candidates:
            meta, _html_bytes = crawler.fetch_detail_meta(url)
            artifact = crawler.download_document_artifact(meta, storage)
            if artifact is None:
                continue
            results.append(
                {
                    "meta": asdict(meta),
                    "file_format": artifact.file_format,
                    "source_url": artifact.source_url,
                    "minio_key": artifact.stored.key,
                    "sha256": artifact.stored.sha256,
                    "byte_size": artifact.stored.byte_size,
                    "http_status": artifact.http_status,
                }
            )
    finally:
        crawler.close()
    return results


@asset(group_name="silver", description="Parses hierarchy, effective dates, citations, and pyvi tokens.")
def parsed_legal_units(bronze_documents: list[dict[str, Any]]) -> list[dict[str, Any]]:
    cfg = get_settings()
    storage = MinIOBronzeStorage(
        endpoint=cfg.minio_endpoint,
        access_key=cfg.minio_root_user,
        secret_key=cfg.minio_root_password,
        bucket=cfg.minio_bucket,
        secure=cfg.minio_secure,
    )
    parsed_items: list[dict[str, Any]] = []
    for item in bronze_documents:
        raw_bytes = storage.get_bytes(item["minio_key"])
        parsed = parse_document_bytes(
            data=raw_bytes,
            file_format=item["file_format"],
            meta=item["meta"],
            apply_segmentation=True,
        )
        parsed_items.append({"item": item, "parsed": parsed})
    return parsed_items


@asset_check(asset=parsed_legal_units, description="Check effective date coverage across parsed documents.")
def check_parsed_effective_dates(parsed_legal_units: list[dict[str, Any]]) -> AssetCheckResult:
    docs = [
        {
            "doc_number": entry["parsed"].doc_number,
            "effective_date": entry["parsed"].effective_date,
            "effective_date_source": entry["parsed"].effective_date_source,
        }
        for entry in parsed_legal_units
    ]
    res = check_missing_effective_dates(docs)
    return AssetCheckResult(passed=res.passed, metadata=res.metrics)


@asset_check(asset=parsed_legal_units, description="Check Chapter->Article->Clause->Point tree integrity.")
def check_parsed_tree_integrity(parsed_legal_units: list[dict[str, Any]]) -> AssetCheckResult:
    all_units: list[dict[str, Any]] = []
    for entry in parsed_legal_units:
        p = entry["parsed"]
        for u in p.units:
            all_units.append(
                {
                    "doc_id": p.doc_number,
                    "unit_code": u.unit_code,
                    "parent_code": u.parent_code,
                    "depth": u.depth,
                }
            )
    res = check_tree_integrity(all_units)
    return AssetCheckResult(passed=res.passed, metadata=res.metrics)


@asset(group_name="silver", description="Generates CPU-safe L2-normalized embeddings for legal units.")
def embedded_unit_versions(parsed_legal_units: list[dict[str, Any]]) -> list[dict[str, Any]]:
    cfg = get_settings()
    embedder = Embedder(
        model_name=cfg.embedding_model,
        embedding_dim=cfg.embedding_dim,
        backend=cfg.embedding_backend,
        batch_size=cfg.embedding_batch_size,
    )
    output: list[dict[str, Any]] = []
    for entry in parsed_legal_units:
        parsed = entry["parsed"]
        texts = [f"{u.hierarchy_path}\n{u.content_text}" for u in parsed.units]
        vecs = embedder.embed_passages(texts)
        output.append({"item": entry["item"], "parsed": parsed, "embeddings": vecs})
    return output


@asset_check(asset=embedded_unit_versions, description="Verify non-empty NFC text and valid vectors.")
def check_embeddings_quality(embedded_unit_versions: list[dict[str, Any]]) -> AssetCheckResult:
    cfg = get_settings()
    versions: list[dict[str, Any]] = []
    for entry in embedded_unit_versions:
        for u, vec in zip(entry["parsed"].units, entry["embeddings"]):
            versions.append({"content_text": u.content_text, "embedding": vec})
    res = check_content_and_embedding_validity(versions, expected_dim=cfg.embedding_dim)
    return AssetCheckResult(passed=res.passed, metadata=res.metrics)


@asset(group_name="gold", description="Loads documents & outbox events into PostgreSQL (Arch A ACID).")
def arch_a_postgres_load(embedded_unit_versions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    cfg = get_settings()
    loader = PostgresLegalLoader(cfg.postgres_dsn, neo4j_enabled=cfg.neo4j_enabled)
    summaries: list[dict[str, Any]] = []
    for entry in embedded_unit_versions:
        summary = loader.apply_document_transactional(
            parsed=entry["parsed"],
            embeddings=entry["embeddings"],
            emit_outbox=True,
        )
        summaries.append(asdict(summary))
    return summaries


@asset(group_name="gold", description="Drains PostgreSQL outbox into OpenSearch & Qdrant (Arch B).")
def arch_b_polyglot_sync(arch_a_postgres_load: list[dict[str, Any]]) -> dict[str, Any]:
    worker = build_live_worker(refresh_os=True)
    res = worker.drain_all()
    return {k: asdict(v) for k, v in res.items()}


@asset_check(asset=arch_b_polyglot_sync, description="Check PG vs OpenSearch vs Qdrant parity.")
def check_sync_parity(arch_b_polyglot_sync: dict[str, Any]) -> AssetCheckResult:
    import psycopg
    from opensearchpy import OpenSearch
    from qdrant_client import QdrantClient

    cfg = get_settings()
    with psycopg.connect(cfg.postgres_dsn) as conn:
        pg_count = int(
            conn.execute("SELECT COUNT(*) FROM legal_unit_versions WHERE is_synthetic = FALSE").fetchone()[0]
        )
    os_client = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    os_count = int(os_client.count(index=cfg.opensearch_index, body={"query": {"term": {"is_synthetic": False}}})["count"])
    qd_client = QdrantClient(url=cfg.qdrant_url)
    qd_count = int(qd_client.count(collection_name=cfg.qdrant_collection, exact=True).count)
    res = check_polyglot_sync_parity(pg_count, os_count, qd_count)
    return AssetCheckResult(passed=res.passed, metadata=res.metrics)
