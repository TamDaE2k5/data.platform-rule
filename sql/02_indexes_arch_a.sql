-- Architecture A specialized indexes (PostgreSQL All-in-One) + Outbox polling indexes

-- Lexical full-text search (accented + unaccented simple dictionary over pyvi-segmented text)
CREATE INDEX IF NOT EXISTS idx_luv_tsv_gin
    ON legal_unit_versions USING gin (content_tsv);

-- Dense vector search (HNSW cosine distance, matching Qdrant m=16, ef_construction=64)
CREATE INDEX IF NOT EXISTS idx_luv_embedding_hnsw
    ON legal_unit_versions USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

-- Temporal effective-period range index
CREATE INDEX IF NOT EXISTS idx_luv_valid_period_gist
    ON legal_unit_versions USING gist (valid_period);

-- Fast filtering by document, repeal flag, and synthetic TN2 benchmark marker
CREATE INDEX IF NOT EXISTS idx_luv_doc_repealed_synth
    ON legal_unit_versions (doc_id, is_repealed, is_synthetic);

-- JSONB context path filtering
CREATE INDEX IF NOT EXISTS idx_luv_context_gin
    ON legal_unit_versions USING gin (context_json jsonb_path_ops);

-- Graph traversal indexes for Recursive CTE
CREATE INDEX IF NOT EXISTS idx_citations_src
    ON legal_citations (source_doc_id, relation_type);

CREATE INDEX IF NOT EXISTS idx_citations_tgt
    ON legal_citations (target_doc_id, relation_type)
    WHERE target_doc_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_citations_tgt_num
    ON legal_citations (target_doc_number);

-- Document hierarchy traversal
CREATE INDEX IF NOT EXISTS idx_legal_units_doc_parent
    ON legal_units (doc_id, parent_unit_id, ordinal);

-- Partial indexes for efficient Outbox Worker polling (Architecture B)
CREATE INDEX IF NOT EXISTS idx_outbox_os_pending
    ON outbox_events (event_id)
    WHERE opensearch_status IN ('PENDING', 'FAILED');

CREATE INDEX IF NOT EXISTS idx_outbox_qd_pending
    ON outbox_events (event_id)
    WHERE qdrant_status IN ('PENDING', 'FAILED');

CREATE INDEX IF NOT EXISTS idx_outbox_neo_pending
    ON outbox_events (event_id)
    WHERE neo4j_status IN ('PENDING', 'FAILED');

-- Convenience view exposing explicit valid_from / valid_to alongside document metadata
CREATE OR REPLACE VIEW v_active_unit_versions AS
SELECT
    v.version_id,
    v.unit_id,
    v.doc_id,
    d.doc_number,
    d.doc_type,
    d.title AS doc_title,
    d.issuing_body,
    d.issued_date,
    u.unit_code,
    u.unit_type,
    u.unit_label,
    u.hierarchy_path,
    u.depth,
    v.version_no,
    lower(v.valid_period) AS valid_from,
    upper(v.valid_period) AS valid_to,
    v.is_repealed,
    v.is_synthetic,
    v.content_text,
    v.content_segmented,
    v.context_json,
    v.content_sha256,
    v.amended_by_doc_id,
    v.created_at
FROM legal_unit_versions v
JOIN legal_units u ON u.unit_id = v.unit_id
JOIN legal_documents d ON d.doc_id = v.doc_id;
