"""Live integration tests against running Docker services (postgres, minio, opensearch, qdrant)."""

from __future__ import annotations

import hashlib
from datetime import date

import psycopg
import pytest
from fastapi.testclient import TestClient
from opensearchpy import OpenSearch
from qdrant_client import QdrantClient

from config import get_settings
from pipeline.storage import MinIOBronzeStorage
from serving.api import create_app


@pytest.mark.integration
def test_postgres_exclusion_constraint_rejects_overlap():
    cfg = get_settings()
    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor() as cur:
            row = cur.execute(
                """
                SELECT unit_id, doc_id, lower(valid_period), upper(valid_period)
                FROM legal_unit_versions
                WHERE is_synthetic = FALSE
                LIMIT 1
                """
            ).fetchone()
            assert row is not None, "Expected real ingested rows in PostgreSQL"
            unit_id, doc_id, vf, vt = row
            with pytest.raises(psycopg.errors.ExclusionViolation):
                cur.execute(
                    """
                    INSERT INTO legal_unit_versions (
                        unit_id, doc_id, version_no, valid_period, is_repealed,
                        is_synthetic, content_text, content_segmented, content_sha256
                    )
                    VALUES (%s, %s, 9999, daterange(%s::date, %s::date, '[)'), FALSE, FALSE, 'dup', 'dup', %s)
                    """,
                    (unit_id, doc_id, vf, vt, hashlib.sha256(b"dup").hexdigest()),
                )
        conn.rollback()


@pytest.mark.integration
def test_polyglot_parity_across_pg_os_qdrant():
    cfg = get_settings()
    with psycopg.connect(cfg.postgres_dsn) as conn:
        pg_cnt = int(
            conn.execute("SELECT COUNT(*) FROM legal_unit_versions WHERE is_synthetic = FALSE").fetchone()[0]
        )
    assert pg_cnt > 0

    os_c = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    os_cnt = int(os_c.count(index=cfg.opensearch_index, body={"query": {"term": {"is_synthetic": False}}})["count"])
    qd_c = QdrantClient(url=cfg.qdrant_url)
    qd_cnt = int(qd_c.count(collection_name=cfg.qdrant_collection, exact=True).count)

    assert os_cnt == pg_cnt, f"OpenSearch ({os_cnt}) != PostgreSQL ({pg_cnt})"
    assert qd_cnt == pg_cnt, f"Qdrant ({qd_cnt}) != PostgreSQL ({pg_cnt})"


@pytest.mark.integration
def test_minio_bronze_sha256_integrity():
    cfg = get_settings()
    storage = MinIOBronzeStorage(
        endpoint=cfg.minio_endpoint,
        access_key=cfg.minio_root_user,
        secret_key=cfg.minio_root_password,
        bucket=cfg.minio_bucket,
        secure=cfg.minio_secure,
    )
    with psycopg.connect(cfg.postgres_dsn) as conn:
        rows = conn.execute("SELECT minio_key, sha256 FROM raw_artifacts LIMIT 5").fetchall()
    assert len(rows) > 0
    for key, expected_sha in rows:
        data = storage.get_bytes(key)
        assert hashlib.sha256(data).hexdigest() == expected_sha


@pytest.mark.integration
def test_live_fastapi_endpoints():
    with TestClient(create_app()) as client:
        rh = client.get("/health")
        assert rh.status_code == 200
        assert rh.json()["status"] == "ok"

        rc = client.post(
            "/compare",
            json={
                "query": "thuế giá trị gia tăng hóa đơn điện tử",
                "as_of_date": date(2024, 8, 15).isoformat(),
                "mode": "hybrid_temporal",
                "top_k": 5,
            },
        )
        assert rc.status_code == 200
        body = rc.json()
        assert len(body["arch_a"]["hits"]) > 0
        assert len(body["arch_b"]["hits"]) > 0
