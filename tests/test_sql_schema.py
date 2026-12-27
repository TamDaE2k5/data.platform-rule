"""Static validation of PostgreSQL SQL schema and Architecture A index files."""

from __future__ import annotations

from pathlib import Path

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def test_core_schema_contains_required_extensions_and_constraints():
    sql = (SQL_DIR / "01_schema_core.sql").read_text(encoding="utf-8")
    for token in (
        "CREATE EXTENSION IF NOT EXISTS btree_gist;",
        "CREATE EXTENSION IF NOT EXISTS vector;",
        "CREATE EXTENSION IF NOT EXISTS unaccent;",
        "CREATE OR REPLACE FUNCTION immutable_unaccent(text)",
        "IMMUTABLE",
        "EXCLUDE USING gist (unit_id WITH =, valid_period WITH &&)",
        "is_synthetic",
        "GENERATED ALWAYS AS",
        "immutable_unaccent(",
        "CREATE TABLE IF NOT EXISTS outbox_events",
        "opensearch_synced_at",
        "qdrant_synced_at",
        "neo4j_synced_at",
        "uq_legal_citations_edge",
    ):
        assert token in sql, f"Missing expected SQL construct: {token}"


def test_arch_a_indexes_file():
    sql = (SQL_DIR / "02_indexes_arch_a.sql").read_text(encoding="utf-8")
    for token in (
        "USING gin (content_tsv)",
        "USING hnsw (embedding vector_cosine_ops)",
        "USING gist (valid_period)",
        "idx_outbox_os_pending",
        "idx_outbox_qd_pending",
        "v_active_unit_versions",
    ):
        assert token in sql, f"Missing expected index/view: {token}"
