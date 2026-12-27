"""Architecture A Retriever: Single PostgreSQL 16 (pgvector + tsvector + daterange + Recursive CTE)."""

from __future__ import annotations

import asyncio
import re
import time
from datetime import date
from typing import Any, Sequence

from psycopg_pool import ConnectionPool

from pipeline.parsers import segment_vietnamese
from serving.models import (
    ArchType,
    GraphEdge,
    GraphLineageResponse,
    LatencyBreakdown,
    SearchHit,
    SearchMode,
    SearchResponse,
)
from serving.rrf import is_valid_at

_VI_STOPWORDS: frozenset[str] = frozenset(
    {
        "là", "gì", "nào", "của", "và", "có", "không", "được", "theo", "về",
        "trong", "cho", "với", "tại", "khi", "như", "thế", "các", "một", "những",
        "từ", "đến", "ở", "đâu", "bao", "nhiêu", "phải", "thì", "hay", "hoặc",
        "bị", "sao", "này", "đó", "nếu", "đã", "đang", "sẽ", "còn", "làm",
        "người", "việc", "đối", "để", "nhưng", "vì", "do", "bằng", "lại",
    }
)


def build_pg_or_tsquery(segmented_query: str) -> str:
    """Build an OR-semantics tsquery string matching OpenSearch BM25 fairness."""
    tokens = re.findall(r"[^\W]+", (segmented_query or "").lower(), flags=re.UNICODE)
    seen: set[str] = set()
    kept: list[str] = []
    for tok in tokens:
        if len(tok) < 2 and not tok.isdigit():
            continue
        plain_parts = tok.split("_")
        if all(p in _VI_STOPWORDS for p in plain_parts):
            continue
        if tok not in seen:
            seen.add(tok)
            kept.append(tok)
    if not kept:
        kept = [t for t in tokens if t][:8]
    return " | ".join(kept[:24])


def _vec_literal(vec: Sequence[float]) -> str:
    return "[" + ",".join(f"{float(x):.7f}" for x in vec) + "]"


class ArchARetriever:
    """Executes BM25/FTS, Vector, Hybrid RRF, and Recursive CTE graph queries on 1 PostgreSQL."""

    def __init__(
        self,
        dsn: str,
        rrf_k: int = 60,
        candidate_pool: int = 60,
        hnsw_ef_search: int = 64,
        min_pool_size: int = 2,
        max_pool_size: int = 25,
    ) -> None:
        self.dsn = dsn
        self.rrf_k = rrf_k
        self.candidate_pool = candidate_pool
        self.hnsw_ef_search = hnsw_ef_search
        self._pool: ConnectionPool | None = None
        self._min_pool_size = min_pool_size
        self._max_pool_size = max_pool_size

    def open(self) -> None:
        if self._pool is None:
            self._pool = ConnectionPool(
                self.dsn,
                min_size=self._min_pool_size,
                max_size=self._max_pool_size,
                open=True,
            )

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    def _get_pool(self) -> ConnectionPool:
        if self._pool is None:
            self.open()
        assert self._pool is not None
        return self._pool

    def _build_sql(self, mode: SearchMode, temporal_filter: bool, include_synthetic: bool) -> str:
        filters: list[str] = []
        if temporal_filter:
            filters.append("v.valid_period @> %(as_of_date)s::date")
            filters.append("v.is_repealed = FALSE")
        if not include_synthetic:
            filters.append("v.is_synthetic = FALSE")
        where_clause = ("WHERE " + " AND ".join(filters)) if filters else ""

        if mode == SearchMode.BM25:
            return f"""
            WITH q AS (
                SELECT (
                    CASE WHEN %(q_or)s <> ''
                         THEN to_tsquery('simple', %(q_or)s) || to_tsquery('simple', immutable_unaccent(%(q_or)s))
                         ELSE plainto_tsquery('simple', %(q_seg)s) || plainto_tsquery('simple', immutable_unaccent(%(q_seg)s))
                    END
                ) AS tsq
            ),
            lex AS (
                SELECT
                    v.version_id,
                    ts_rank_cd(v.content_tsv, q.tsq) AS score,
                    ROW_NUMBER() OVER (ORDER BY ts_rank_cd(v.content_tsv, q.tsq) DESC, v.version_id ASC) AS lex_rank
                FROM legal_unit_versions v, q
                {where_clause + (' AND ' if where_clause else 'WHERE ')} v.content_tsv @@ q.tsq
                ORDER BY score DESC, v.version_id ASC
                LIMIT %(top_k)s
            )
            SELECT
                v.version_id, v.unit_id, v.doc_id, d.doc_number, d.doc_type,
                u.unit_code, u.unit_label, u.hierarchy_path, v.content_text,
                lower(v.valid_period) AS valid_from, upper(v.valid_period) AS valid_to,
                v.is_repealed, lex.score::float8 AS score,
                lex.lex_rank::int AS lexical_rank, NULL::int AS vector_rank
            FROM lex
            JOIN legal_unit_versions v ON v.version_id = lex.version_id
            JOIN legal_units u ON u.unit_id = v.unit_id
            JOIN legal_documents d ON d.doc_id = v.doc_id
            ORDER BY lex.lex_rank ASC
            """

        if mode == SearchMode.VECTOR:
            return f"""
            WITH vec_raw AS (
                SELECT
                    v.version_id,
                    (v.embedding <=> %(q_vec)s::vector) AS dist
                FROM legal_unit_versions v
                {where_clause + (' AND ' if where_clause else 'WHERE ')} v.embedding IS NOT NULL
                ORDER BY v.embedding <=> %(q_vec)s::vector ASC
                LIMIT %(top_k)s
            ),
            vec AS (
                SELECT
                    version_id,
                    (1.0 - dist) AS score,
                    ROW_NUMBER() OVER (ORDER BY dist ASC, version_id ASC) AS vec_rank
                FROM vec_raw
            )
            SELECT
                v.version_id, v.unit_id, v.doc_id, d.doc_number, d.doc_type,
                u.unit_code, u.unit_label, u.hierarchy_path, v.content_text,
                lower(v.valid_period) AS valid_from, upper(v.valid_period) AS valid_to,
                v.is_repealed, vec.score::float8 AS score,
                NULL::int AS lexical_rank, vec.vec_rank::int AS vector_rank
            FROM vec
            JOIN legal_unit_versions v ON v.version_id = vec.version_id
            JOIN legal_units u ON u.unit_id = v.unit_id
            JOIN legal_documents d ON d.doc_id = v.doc_id
            ORDER BY vec.vec_rank ASC
            """

        # HYBRID_NO_TEMPORAL or HYBRID_TEMPORAL — single SQL round-trip RRF
        return f"""
        WITH q AS (
            SELECT (
                CASE WHEN %(q_or)s <> ''
                     THEN to_tsquery('simple', %(q_or)s) || to_tsquery('simple', immutable_unaccent(%(q_or)s))
                     ELSE plainto_tsquery('simple', %(q_seg)s) || plainto_tsquery('simple', immutable_unaccent(%(q_seg)s))
                END
            ) AS tsq
        ),
        lex AS (
            SELECT
                v.version_id,
                ROW_NUMBER() OVER (ORDER BY ts_rank_cd(v.content_tsv, q.tsq) DESC, v.version_id ASC) AS r
            FROM legal_unit_versions v, q
            {where_clause + (' AND ' if where_clause else 'WHERE ')} v.content_tsv @@ q.tsq
            ORDER BY ts_rank_cd(v.content_tsv, q.tsq) DESC, v.version_id ASC
            LIMIT %(cand_pool)s
        ),
        vec_raw AS (
            SELECT
                v.version_id,
                (v.embedding <=> %(q_vec)s::vector) AS dist
            FROM legal_unit_versions v
            {where_clause + (' AND ' if where_clause else 'WHERE ')} v.embedding IS NOT NULL
            ORDER BY v.embedding <=> %(q_vec)s::vector ASC
            LIMIT %(cand_pool)s
        ),
        vec AS (
            SELECT
                version_id,
                ROW_NUMBER() OVER (ORDER BY dist ASC, version_id ASC) AS r
            FROM vec_raw
        ),
        fused AS (
            SELECT
                COALESCE(lex.version_id, vec.version_id) AS version_id,
                (COALESCE(1.0 / (%(rrf_k)s + lex.r), 0.0) + COALESCE(1.0 / (%(rrf_k)s + vec.r), 0.0))::float8 AS score,
                lex.r::int AS lexical_rank,
                vec.r::int AS vector_rank
            FROM lex
            FULL OUTER JOIN vec ON lex.version_id = vec.version_id
            ORDER BY score DESC, LEAST(COALESCE(lex.r, 1000000), COALESCE(vec.r, 1000000)) ASC, version_id ASC
            LIMIT %(top_k)s
        )
        SELECT
            v.version_id, v.unit_id, v.doc_id, d.doc_number, d.doc_type,
            u.unit_code, u.unit_label, u.hierarchy_path, v.content_text,
            lower(v.valid_period) AS valid_from, upper(v.valid_period) AS valid_to,
            v.is_repealed, fused.score, fused.lexical_rank, fused.vector_rank
        FROM fused
        JOIN legal_unit_versions v ON v.version_id = fused.version_id
        JOIN legal_units u ON u.unit_id = v.unit_id
        JOIN legal_documents d ON d.doc_id = v.doc_id
        ORDER BY fused.score DESC, fused.version_id ASC
        """

    def search_sync(
        self,
        query: str,
        as_of_date: date,
        mode: SearchMode = SearchMode.HYBRID_TEMPORAL,
        top_k: int = 10,
        query_embedding: Sequence[float] | None = None,
        include_synthetic: bool = False,
        temporal_filter: bool | None = None,
    ) -> SearchResponse:
        if mode != SearchMode.BM25 and query_embedding is None:
            raise ValueError(f"Mode {mode.value} requires query_embedding")

        use_temporal = (mode != SearchMode.HYBRID_NO_TEMPORAL) if temporal_filter is None else temporal_filter
        sql = self._build_sql(mode, temporal_filter=use_temporal, include_synthetic=include_synthetic)
        q_seg = segment_vietnamese(query)
        q_or = build_pg_or_tsquery(q_seg)
        params: dict[str, Any] = {
            "q_seg": q_seg,
            "q_or": q_or,
            "q_vec": _vec_literal(query_embedding) if query_embedding is not None else None,
            "as_of_date": as_of_date,
            "top_k": top_k,
            "cand_pool": max(self.candidate_pool, top_k),
            "rrf_k": self.rrf_k,
        }

        t0 = time.perf_counter()
        pool = self._get_pool()
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL hnsw.ef_search = {int(self.hnsw_ef_search)}")
                cur.execute(sql, params)
                rows = cur.fetchall()
                cols = [desc.name for desc in cur.description]
        total_ms = (time.perf_counter() - t0) * 1000.0

        hits: list[SearchHit] = []
        for row in rows:
            rec = dict(zip(cols, row))
            valid_now = is_valid_at(rec["valid_from"], rec["valid_to"], as_of_date, bool(rec["is_repealed"]))
            hits.append(
                SearchHit(
                    version_id=int(rec["version_id"]),
                    unit_id=int(rec["unit_id"]),
                    doc_id=int(rec["doc_id"]),
                    doc_number=rec["doc_number"],
                    doc_type=rec["doc_type"],
                    unit_code=rec["unit_code"],
                    unit_label=rec["unit_label"],
                    hierarchy_path=rec["hierarchy_path"],
                    content_text=rec["content_text"],
                    valid_from=rec["valid_from"],
                    valid_to=rec["valid_to"],
                    is_repealed=bool(rec["is_repealed"]),
                    is_valid_at_query_date=valid_now,
                    score=float(rec["score"]),
                    lexical_rank=rec["lexical_rank"],
                    vector_rank=rec["vector_rank"],
                )
            )
        return SearchResponse(
            arch=ArchType.ARCH_A,
            mode=mode,
            query=query,
            as_of_date=as_of_date,
            hits=hits,
            latency=LatencyBreakdown(total_ms=round(total_ms, 3), db_ms=round(total_ms, 3)),
        )

    async def search(
        self,
        query: str,
        as_of_date: date,
        mode: SearchMode = SearchMode.HYBRID_TEMPORAL,
        top_k: int = 10,
        query_embedding: Sequence[float] | None = None,
        include_synthetic: bool = False,
        temporal_filter: bool | None = None,
    ) -> SearchResponse:
        return await asyncio.to_thread(
            self.search_sync,
            query,
            as_of_date,
            mode,
            top_k,
            query_embedding,
            include_synthetic,
            temporal_filter,
        )

    def explain_query(
        self,
        query: str,
        as_of_date: date,
        mode: SearchMode,
        top_k: int,
        query_embedding: Sequence[float] | None = None,
        include_synthetic: bool = False,
        temporal_filter: bool | None = None,
    ) -> str:
        use_temporal = (mode != SearchMode.HYBRID_NO_TEMPORAL) if temporal_filter is None else temporal_filter
        sql = "EXPLAIN (ANALYZE, BUFFERS) " + self._build_sql(
            mode, temporal_filter=use_temporal, include_synthetic=include_synthetic
        )
        q_seg = segment_vietnamese(query)
        params: dict[str, Any] = {
            "q_seg": q_seg,
            "q_or": build_pg_or_tsquery(q_seg),
            "q_vec": _vec_literal(query_embedding) if query_embedding is not None else None,
            "as_of_date": as_of_date,
            "top_k": top_k,
            "cand_pool": max(self.candidate_pool, top_k),
            "rrf_k": self.rrf_k,
        }
        pool = self._get_pool()
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL hnsw.ef_search = {int(self.hnsw_ef_search)}")
                cur.execute(sql, params)
                return "\n".join(row[0] for row in cur.fetchall())

    def get_citation_lineage(self, doc_number: str, max_hops: int = 2) -> GraphLineageResponse:
        """Multi-hop citation lineage using PostgreSQL Recursive CTE with cycle protection."""
        sql = """
        WITH RECURSIVE walk AS (
            SELECT
                d_src.doc_number AS source_doc_number,
                c.target_doc_number AS target_doc_number,
                c.relation_type,
                c.target_unit_code,
                1 AS hop,
                ARRAY[d_src.doc_number, c.target_doc_number] AS visited
            FROM legal_citations c
            JOIN legal_documents d_src ON d_src.doc_id = c.source_doc_id
            WHERE d_src.doc_number = %(doc_number)s

            UNION ALL

            SELECT
                d_next.doc_number AS source_doc_number,
                c2.target_doc_number,
                c2.relation_type,
                c2.target_unit_code,
                w.hop + 1 AS hop,
                w.visited || c2.target_doc_number
            FROM walk w
            JOIN legal_documents d_next ON d_next.doc_number = w.target_doc_number
            JOIN legal_citations c2 ON c2.source_doc_id = d_next.doc_id
            WHERE w.hop < %(max_hops)s
              AND NOT (c2.target_doc_number = ANY(w.visited))
        )
        SELECT DISTINCT source_doc_number, target_doc_number, relation_type, target_unit_code, hop
        FROM walk
        ORDER BY hop ASC, source_doc_number ASC, target_doc_number ASC
        LIMIT 200
        """
        t0 = time.perf_counter()
        pool = self._get_pool()
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, {"doc_number": doc_number, "max_hops": max_hops})
                rows = cur.fetchall()
        ms = (time.perf_counter() - t0) * 1000.0
        edges = [
            GraphEdge(
                source_doc_number=r[0],
                target_doc_number=r[1],
                relation_type=r[2],
                target_unit_code=r[3],
                hop=int(r[4]),
            )
            for r in rows
        ]
        return GraphLineageResponse(
            engine="postgres_recursive_cte",
            doc_number=doc_number,
            max_hops=max_hops,
            edges=edges,
            latency_ms=round(ms, 3),
        )
