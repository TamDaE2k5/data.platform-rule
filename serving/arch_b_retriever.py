"""Architecture B Retriever: Async parallel OpenSearch (BM25) + Qdrant (HNSW) + PostgreSQL hydrate."""

from __future__ import annotations

import asyncio
import time
from datetime import date
from typing import Any, Sequence

import httpx
from psycopg_pool import ConnectionPool

from pipeline.parsers import segment_vietnamese
from pipeline.sync_polyglot import date_to_qdrant_int
from serving.models import (
    ArchType,
    LatencyBreakdown,
    SearchHit,
    SearchMode,
    SearchResponse,
)
from serving.rrf import is_valid_at, reciprocal_rank_fusion


def build_opensearch_query(
    query: str,
    as_of_date: date,
    top_k: int,
    temporal_filter: bool = True,
    include_synthetic: bool = False,
) -> dict[str, Any]:
    q_seg = segment_vietnamese(query)
    filters: list[dict[str, Any]] = []
    if temporal_filter:
        d_str = as_of_date.isoformat()
        filters.append({"term": {"is_repealed": False}})
        filters.append({"range": {"valid_from": {"lte": d_str}}})
        filters.append(
            {
                "bool": {
                    "should": [
                        {"range": {"valid_to": {"gt": d_str}}},
                        {"bool": {"must_not": {"exists": {"field": "valid_to"}}}},
                    ],
                    "minimum_should_match": 1,
                }
            }
        )
    if not include_synthetic:
        filters.append({"term": {"is_synthetic": False}})

    return {
        "size": top_k,
        "_source": ["version_id", "unit_id", "doc_id", "doc_number", "valid_from", "valid_to", "is_repealed"],
        "query": {
            "bool": {
                "must": [
                    {
                        "multi_match": {
                            "query": q_seg,
                            "fields": [
                                "content_segmented^2",
                                "content_segmented.folded^1.5",
                                "content_text",
                                "content_text.folded",
                                "unit_label^1.2",
                            ],
                        }
                    }
                ],
                "filter": filters,
            }
        },
    }


def build_qdrant_search_body(
    query_embedding: Sequence[float],
    as_of_date: date,
    top_k: int,
    temporal_filter: bool = True,
    include_synthetic: bool = False,
    hnsw_ef: int = 64,
) -> dict[str, Any]:
    must: list[dict[str, Any]] = []
    if temporal_filter:
        d_int = date_to_qdrant_int(as_of_date)
        must.append({"key": "is_repealed", "match": {"value": False}})
        must.append({"key": "valid_from_int", "range": {"lte": d_int}})
        must.append({"key": "valid_to_int", "range": {"gt": d_int}})
    if not include_synthetic:
        must.append({"key": "is_synthetic", "match": {"value": False}})

    body: dict[str, Any] = {
        "vector": [float(x) for x in query_embedding],
        "limit": top_k,
        "with_payload": ["version_id", "valid_from_int", "valid_to_int", "is_repealed"],
        "params": {"hnsw_ef": hnsw_ef},
    }
    if must:
        body["filter"] = {"must": must}
    return body


class ArchBRetriever:
    """Async parallel scatter-gather over OpenSearch + Qdrant followed by RRF + PG hydration."""

    def __init__(
        self,
        pg_dsn: str,
        opensearch_url: str,
        opensearch_index: str,
        qdrant_url: str,
        qdrant_collection: str,
        rrf_k: int = 60,
        candidate_pool: int = 60,
        hnsw_ef: int = 64,
        timeout_sec: float = 15.0,
    ) -> None:
        self.pg_dsn = pg_dsn
        self.opensearch_url = opensearch_url.rstrip("/")
        self.opensearch_index = opensearch_index
        self.qdrant_url = qdrant_url.rstrip("/")
        self.qdrant_collection = qdrant_collection
        self.rrf_k = rrf_k
        self.candidate_pool = candidate_pool
        self.hnsw_ef = hnsw_ef
        self.timeout_sec = timeout_sec
        self._pool: ConnectionPool | None = None
        self._http: httpx.AsyncClient | None = None

    def open(self) -> None:
        if self._pool is None:
            self._pool = ConnectionPool(self.pg_dsn, min_size=2, max_size=25, open=True)
        if self._http is None:
            limits = httpx.Limits(max_connections=120, max_keepalive_connections=60)
            self._http = httpx.AsyncClient(timeout=self.timeout_sec, limits=limits)

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    def _get_pool(self) -> ConnectionPool:
        if self._pool is None:
            self.open()
        assert self._pool is not None
        return self._pool

    def _get_http(self) -> httpx.AsyncClient:
        if self._http is None:
            self.open()
        assert self._http is not None
        return self._http

    async def _query_opensearch(
        self,
        query: str,
        as_of_date: date,
        limit: int,
        temporal_filter: bool,
        include_synthetic: bool,
    ) -> tuple[list[tuple[int, float]], float]:
        client = self._get_http()
        body = build_opensearch_query(query, as_of_date, limit, temporal_filter, include_synthetic)
        url = f"{self.opensearch_url}/{self.opensearch_index}/_search"
        t0 = time.perf_counter()
        resp = await client.post(url, json=body)
        resp.raise_for_status()
        ms = (time.perf_counter() - t0) * 1000.0
        hits = resp.json().get("hits", {}).get("hits", [])
        return [(int(h["_source"]["version_id"]), float(h.get("_score") or 0.0)) for h in hits], ms

    async def _query_qdrant(
        self,
        query_embedding: Sequence[float],
        as_of_date: date,
        limit: int,
        temporal_filter: bool,
        include_synthetic: bool,
    ) -> tuple[list[tuple[int, float]], float]:
        client = self._get_http()
        body = build_qdrant_search_body(
            query_embedding, as_of_date, limit, temporal_filter, include_synthetic, self.hnsw_ef
        )
        url = f"{self.qdrant_url}/collections/{self.qdrant_collection}/points/search"
        t0 = time.perf_counter()
        resp = await client.post(url, json=body)
        resp.raise_for_status()
        ms = (time.perf_counter() - t0) * 1000.0
        points = resp.json().get("result", [])
        return [(int(p["id"]), float(p.get("score") or 0.0)) for p in points], ms

    def _hydrate_from_postgres_sync(self, version_ids: Sequence[int]) -> tuple[dict[int, dict[str, Any]], float]:
        if not version_ids:
            return {}, 0.0
        t0 = time.perf_counter()
        pool = self._get_pool()
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        v.version_id, v.unit_id, v.doc_id, d.doc_number, d.doc_type,
                        u.unit_code, u.unit_label, u.hierarchy_path, v.content_text,
                        lower(v.valid_period) AS valid_from, upper(v.valid_period) AS valid_to,
                        v.is_repealed
                    FROM legal_unit_versions v
                    JOIN legal_units u ON u.unit_id = v.unit_id
                    JOIN legal_documents d ON d.doc_id = v.doc_id
                    WHERE v.version_id = ANY(%s)
                    """,
                    (list(version_ids),),
                )
                rows = cur.fetchall()
                cols = [desc.name for desc in cur.description]
        ms = (time.perf_counter() - t0) * 1000.0
        return {int(r[0]): dict(zip(cols, r)) for r in rows}, ms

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
        if mode != SearchMode.BM25 and query_embedding is None:
            raise ValueError(f"Mode {mode.value} requires query_embedding")

        use_temporal = (mode != SearchMode.HYBRID_NO_TEMPORAL) if temporal_filter is None else temporal_filter
        t_start = time.perf_counter()
        os_ms: float | None = None
        qd_ms: float | None = None
        lex_ranked: list[tuple[int, float]] = []
        vec_ranked: list[tuple[int, float]] = []

        if mode == SearchMode.BM25:
            lex_ranked, os_ms = await self._query_opensearch(
                query, as_of_date, top_k, use_temporal, include_synthetic
            )
            ranked = [
                (vid, score, idx, None)
                for idx, (vid, score) in enumerate(lex_ranked, start=1)
            ]
            rrf_ms = 0.0
        elif mode == SearchMode.VECTOR:
            assert query_embedding is not None
            vec_ranked, qd_ms = await self._query_qdrant(
                query_embedding, as_of_date, top_k, use_temporal, include_synthetic
            )
            ranked = [
                (vid, score, None, idx)
                for idx, (vid, score) in enumerate(vec_ranked, start=1)
            ]
            rrf_ms = 0.0
        else:
            assert query_embedding is not None
            pool_limit = max(self.candidate_pool, top_k)
            (lex_ranked, os_ms), (vec_ranked, qd_ms) = await asyncio.gather(
                self._query_opensearch(query, as_of_date, pool_limit, use_temporal, include_synthetic),
                self._query_qdrant(query_embedding, as_of_date, pool_limit, use_temporal, include_synthetic),
            )
            t_rrf = time.perf_counter()
            fused = reciprocal_rank_fusion(
                lexical_ids=[vid for vid, _ in lex_ranked],
                vector_ids=[vid for vid, _ in vec_ranked],
                k=self.rrf_k,
                top_k=top_k,
            )
            rrf_ms = (time.perf_counter() - t_rrf) * 1000.0
            ranked = [(r.doc_id, r.score, r.lexical_rank, r.vector_rank) for r in fused]

        top_ids = [vid for vid, _, _, _ in ranked]
        hydrated, pg_ms = await asyncio.to_thread(self._hydrate_from_postgres_sync, top_ids)

        missing_in_pg: list[int] = []
        hits: list[SearchHit] = []
        split_brain = False

        # Detect eventual-consistency divergence between OpenSearch and Qdrant candidate sets
        if mode in {SearchMode.HYBRID_TEMPORAL, SearchMode.HYBRID_NO_TEMPORAL}:
            os_set = {vid for vid, _ in lex_ranked}
            qd_set = {vid for vid, _ in vec_ranked}
            # Only flag split brain if a hit present in one store is expired/missing in PG
            for vid in os_set ^ qd_set:
                if vid in hydrated:
                    rec = hydrated[vid]
                    if use_temporal and not is_valid_at(
                        rec["valid_from"], rec["valid_to"], as_of_date, bool(rec["is_repealed"])
                    ):
                        split_brain = True

        for vid, score, lr, vr in ranked:
            rec = hydrated.get(vid)
            if rec is None:
                missing_in_pg.append(vid)
                split_brain = True
                continue
            valid_now = is_valid_at(rec["valid_from"], rec["valid_to"], as_of_date, bool(rec["is_repealed"]))
            if use_temporal and not valid_now:
                # Downstream store has stale valid_to compared to PG System of Record!
                split_brain = True
            hits.append(
                SearchHit(
                    version_id=vid,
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
                    score=float(score),
                    lexical_rank=lr,
                    vector_rank=vr,
                )
            )

        total_ms = (time.perf_counter() - t_start) * 1000.0
        return SearchResponse(
            arch=ArchType.ARCH_B,
            mode=mode,
            query=query,
            as_of_date=as_of_date,
            hits=hits,
            latency=LatencyBreakdown(
                total_ms=round(total_ms, 3),
                opensearch_ms=round(os_ms, 3) if os_ms is not None else None,
                qdrant_ms=round(qd_ms, 3) if qd_ms is not None else None,
                rrf_ms=round(rrf_ms, 3),
                pg_hydrate_ms=round(pg_ms, 3),
            ),
            split_brain_detected=split_brain,
            missing_in_pg_ids=missing_in_pg,
        )
