"""Wait for all services, verify PostgreSQL schema/extensions, and initialize MinIO/OS/Qdrant/(Neo4j)."""

from __future__ import annotations

import time

import httpx
import psycopg

from config import get_settings
from pipeline.storage import MinIOBronzeStorage
from pipeline.sync_polyglot import ensure_opensearch_index, ensure_qdrant_collection


def wait_for(label: str, fn, retries: int = 30, delay_sec: float = 2.0) -> None:
    last_err = None
    for _ in range(retries):
        try:
            fn()
            print(f"[OK] {label}")
            return
        except Exception as exc:
            last_err = exc
            time.sleep(delay_sec)
    raise RuntimeError(f"Timed out waiting for {label}: {last_err}")


def main() -> None:
    cfg = get_settings()

    def check_pg():
        with psycopg.connect(cfg.postgres_dsn, connect_timeout=3) as conn:
            conn.execute("SELECT 1")

    wait_for("PostgreSQL", check_pg)
    wait_for("OpenSearch", lambda: httpx.get(f"{cfg.opensearch_url}/_cluster/health", timeout=3).raise_for_status())
    wait_for("Qdrant", lambda: httpx.get(f"{cfg.qdrant_url}/collections", timeout=3).raise_for_status())

    # Verify core schema & extensions exist
    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor() as cur:
            exts = {r[0] for r in cur.execute("SELECT extname FROM pg_extension").fetchall()}
            for req_ext in ("vector", "btree_gist", "unaccent"):
                if req_ext not in exts:
                    raise RuntimeError(f"Missing required PostgreSQL extension: {req_ext}")
            tables = {
                r[0]
                for r in cur.execute(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
                ).fetchall()
            }
            for req_tbl in ("legal_documents", "legal_units", "legal_unit_versions", "legal_citations", "outbox_events"):
                if req_tbl not in tables:
                    raise RuntimeError(f"Missing required table: {req_tbl}")
    print("[OK] PostgreSQL extensions & schema verified")

    # Initialize MinIO bucket
    storage = MinIOBronzeStorage(
        endpoint=cfg.minio_endpoint,
        access_key=cfg.minio_root_user,
        secret_key=cfg.minio_root_password,
        bucket=cfg.minio_bucket,
        secure=cfg.minio_secure,
    )
    wait_for("MinIO bucket", storage.ensure_bucket)

    # Initialize OpenSearch Vietnamese BM25 index
    from opensearchpy import OpenSearch

    os_client = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    ensure_opensearch_index(os_client, cfg.opensearch_index)
    print(f"[OK] OpenSearch index '{cfg.opensearch_index}' ready")

    # Initialize Qdrant collection matching pgvector HNSW (m=16, ef_construct=64)
    from qdrant_client import QdrantClient

    qd_client = QdrantClient(url=cfg.qdrant_url)
    ensure_qdrant_collection(qd_client, cfg.qdrant_collection, embedding_dim=cfg.embedding_dim)
    print(f"[OK] Qdrant collection '{cfg.qdrant_collection}' ready")

    if cfg.neo4j_enabled:
        from serving.graph_neo4j import Neo4jGraphClient

        neo = Neo4jGraphClient(cfg.neo4j_uri, cfg.neo4j_user, cfg.neo4j_password)
        try:
            neo.ensure_constraints()
            print("[OK] Neo4j constraints ready")
        finally:
            neo.close()


if __name__ == "__main__":
    main()
