-- Core normalized schema for Vietnamese Tax & E-Invoicing Legal Data Platform (DAE1411)
-- Supports:
--   Architecture A: PostgreSQL All-in-One (relational + temporal daterange + full-text + pgvector + graph)
--   Architecture B: PostgreSQL System of Record + Transactional Outbox for OpenSearch / Qdrant / Neo4j

CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS unaccent;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- IMMUTABLE wrapper required for GENERATED ALWAYS STORED tsvector column.
CREATE OR REPLACE FUNCTION immutable_unaccent(text)
RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
STRICT
AS $$
    SELECT public.unaccent('public.unaccent', $1);
$$;

-- Immutable raw downloaded artifacts stored in MinIO (Bronze layer)
CREATE TABLE IF NOT EXISTS raw_artifacts (
    artifact_id     BIGSERIAL PRIMARY KEY,
    source_url      TEXT NOT NULL,
    congbao_id      TEXT,
    file_format     TEXT NOT NULL CHECK (file_format IN ('docx', 'pdf', 'html', 'json')),
    minio_bucket    TEXT NOT NULL,
    minio_key       TEXT NOT NULL,
    sha256          CHAR(64) NOT NULL UNIQUE,
    byte_size       BIGINT NOT NULL CHECK (byte_size >= 0),
    http_status     INT,
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Canonical legal documents (Luật, Nghị định, Thông tư, VBHN, Nghị quyết)
CREATE TABLE IF NOT EXISTS legal_documents (
    doc_id                  BIGSERIAL PRIMARY KEY,
    doc_number              TEXT NOT NULL UNIQUE,
    doc_type                TEXT NOT NULL,
    title                   TEXT NOT NULL,
    issuing_body            TEXT,
    signer                  TEXT,
    issued_date             DATE,
    effective_date          DATE,
    expiry_date             DATE,
    effective_date_source   TEXT NOT NULL DEFAULT 'missing'
                            CHECK (effective_date_source IN (
                                'metadata', 'body_range', 'body_explicit',
                                'body_relative', 'body_immediate', 'vbhn_preamble',
                                'fallback_issued', 'missing'
                            )),
    gazette_number          TEXT,
    status                  TEXT NOT NULL DEFAULT 'ACTIVE'
                            CHECK (status IN ('ACTIVE', 'AMENDED', 'EXPIRED', 'REPEALED', 'CONSOLIDATED')),
    domain_branch           TEXT NOT NULL DEFAULT 'tax_einvoice',
    crawl_hop               INT NOT NULL DEFAULT 0 CHECK (crawl_hop >= 0),
    source_url              TEXT,
    raw_artifact_id         BIGINT REFERENCES raw_artifacts(artifact_id) ON DELETE SET NULL,
    metadata_json           JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Hierarchical structural tree of a document: Chapter -> Section -> Article -> Clause -> Point
CREATE TABLE IF NOT EXISTS legal_units (
    unit_id         BIGSERIAL PRIMARY KEY,
    doc_id          BIGINT NOT NULL REFERENCES legal_documents(doc_id) ON DELETE CASCADE,
    unit_code       TEXT NOT NULL,
    parent_unit_id  BIGINT REFERENCES legal_units(unit_id) ON DELETE CASCADE,
    unit_type       TEXT NOT NULL CHECK (unit_type IN ('chapter', 'section', 'article', 'clause', 'point')),
    unit_label      TEXT NOT NULL,
    hierarchy_path  TEXT NOT NULL,
    depth           SMALLINT NOT NULL CHECK (depth >= 0 AND depth <= 5),
    ordinal         INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (doc_id, unit_code)
);

-- Bi-temporal/effective-date versioned text + lexical TSV + dense vector per unit
-- valid_period uses half-open interval [valid_from, valid_to); NULL upper = unbounded (infinity)
CREATE TABLE IF NOT EXISTS legal_unit_versions (
    version_id          BIGSERIAL PRIMARY KEY,
    unit_id             BIGINT NOT NULL REFERENCES legal_units(unit_id) ON DELETE CASCADE,
    doc_id              BIGINT NOT NULL REFERENCES legal_documents(doc_id) ON DELETE CASCADE,
    version_no          INT NOT NULL DEFAULT 1 CHECK (version_no >= 1),
    amended_by_doc_id   BIGINT REFERENCES legal_documents(doc_id) ON DELETE SET NULL,
    valid_period        DATERANGE NOT NULL,
    is_repealed         BOOLEAN NOT NULL DEFAULT FALSE,
    is_synthetic        BOOLEAN NOT NULL DEFAULT FALSE,
    content_text        TEXT NOT NULL,
    content_segmented   TEXT NOT NULL,
    content_tsv         TSVECTOR GENERATED ALWAYS AS (
                            to_tsvector('simple', coalesce(content_segmented, ''))
                            || to_tsvector('simple', immutable_unaccent(coalesce(content_segmented, '')))
                        ) STORED,
    embedding           vector(384),
    context_json        JSONB NOT NULL DEFAULT '{}'::jsonb,
    content_sha256      CHAR(64) NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT valid_period_nonempty CHECK (NOT isempty(valid_period)),
    CONSTRAINT no_overlapping_valid_period EXCLUDE USING gist (unit_id WITH =, valid_period WITH &&),
    UNIQUE (unit_id, version_no)
);

-- Directed citation/relationship graph between legal documents and units
CREATE TABLE IF NOT EXISTS legal_citations (
    citation_id         BIGSERIAL PRIMARY KEY,
    source_doc_id       BIGINT NOT NULL REFERENCES legal_documents(doc_id) ON DELETE CASCADE,
    source_unit_id      BIGINT REFERENCES legal_units(unit_id) ON DELETE SET NULL,
    target_doc_number   TEXT NOT NULL,
    target_doc_id       BIGINT REFERENCES legal_documents(doc_id) ON DELETE SET NULL,
    target_unit_code    TEXT,
    target_unit_id      BIGINT REFERENCES legal_units(unit_id) ON DELETE SET NULL,
    relation_type       TEXT NOT NULL CHECK (relation_type IN (
                            'AMENDS', 'REPEALS', 'REPLACES', 'GUIDES',
                            'BASED_ON', 'CITES', 'CONSOLIDATES'
                        )),
    effective_date      DATE,
    evidence_text       TEXT,
    source_origin       TEXT NOT NULL DEFAULT 'body_regex'
                        CHECK (source_origin IN ('luocdo', 'body_regex', 'manual_seed')),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_legal_citations_edge
    ON legal_citations (source_doc_id, target_doc_number, relation_type, COALESCE(target_unit_code, ''));

-- Audit log of applied unit-level amendments (powers TN3 & lineage analysis)
CREATE TABLE IF NOT EXISTS legal_amendments (
    amendment_id    BIGSERIAL PRIMARY KEY,
    amending_doc_id BIGINT NOT NULL REFERENCES legal_documents(doc_id) ON DELETE CASCADE,
    target_unit_id  BIGINT NOT NULL REFERENCES legal_units(unit_id) ON DELETE CASCADE,
    old_version_id  BIGINT REFERENCES legal_unit_versions(version_id) ON DELETE SET NULL,
    new_version_id  BIGINT REFERENCES legal_unit_versions(version_id) ON DELETE SET NULL,
    action_type     TEXT NOT NULL CHECK (action_type IN ('AMEND', 'REPEAL', 'REPLACE', 'EXTEND')),
    effective_date  DATE NOT NULL,
    applied_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional Outbox Pattern for Architecture B (PostgreSQL -> OpenSearch / Qdrant / Neo4j)
-- Per-sink timestamps enable exact empirical measurement of TN3 inconsistency window.
CREATE TABLE IF NOT EXISTS outbox_events (
    event_id                BIGSERIAL PRIMARY KEY,
    aggregate_type          TEXT NOT NULL CHECK (aggregate_type IN ('UNIT_VERSION', 'CITATION', 'DOCUMENT')),
    aggregate_id            BIGINT NOT NULL,
    event_type              TEXT NOT NULL CHECK (event_type IN ('UPSERT_VERSION', 'CLOSE_VERSION', 'DELETE_VERSION', 'UPSERT_CITATION')),
    payload                 JSONB NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),

    opensearch_status       TEXT NOT NULL DEFAULT 'PENDING'
                            CHECK (opensearch_status IN ('PENDING', 'SYNCED', 'FAILED', 'SKIPPED')),
    opensearch_synced_at    TIMESTAMPTZ,
    opensearch_attempts     INT NOT NULL DEFAULT 0,
    opensearch_error        TEXT,

    qdrant_status           TEXT NOT NULL DEFAULT 'PENDING'
                            CHECK (qdrant_status IN ('PENDING', 'SYNCED', 'FAILED', 'SKIPPED')),
    qdrant_synced_at        TIMESTAMPTZ,
    qdrant_attempts         INT NOT NULL DEFAULT 0,
    qdrant_error            TEXT,

    neo4j_status            TEXT NOT NULL DEFAULT 'SKIPPED'
                            CHECK (neo4j_status IN ('PENDING', 'SYNCED', 'FAILED', 'SKIPPED')),
    neo4j_synced_at         TIMESTAMPTZ,
    neo4j_attempts          INT NOT NULL DEFAULT 0,
    neo4j_error             TEXT
);
