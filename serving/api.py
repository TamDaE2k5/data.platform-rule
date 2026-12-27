"""FastAPI serving API with dependency-injectable retrievers (safe to import offline)."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query

from config import get_settings
from pipeline.embedder import Embedder
from serving.arch_a_retriever import ArchARetriever
from serving.arch_b_retriever import ArchBRetriever
from serving.models import (
    ArchType,
    CompareResponse,
    GraphLineageResponse,
    HealthResponse,
    SearchMode,
    SearchRequest,
    SearchResponse,
)


class AppDependencies:
    """Container holding lazily-opened retrievers and embedder (easy to swap in tests)."""

    def __init__(
        self,
        arch_a: Any = None,
        arch_b: Any = None,
        embedder: Any = None,
        neo4j_client: Any = None,
    ) -> None:
        self.arch_a = arch_a
        self.arch_b = arch_b
        self.embedder = embedder
        self.neo4j_client = neo4j_client

    def ensure_live(self) -> None:
        cfg = get_settings()
        if self.embedder is None:
            self.embedder = Embedder(
                model_name=cfg.embedding_model,
                embedding_dim=cfg.embedding_dim,
                backend=cfg.embedding_backend,
                batch_size=cfg.embedding_batch_size,
            )
        if self.arch_a is None:
            self.arch_a = ArchARetriever(dsn=cfg.postgres_dsn, rrf_k=cfg.rrf_k)
        if self.arch_b is None:
            self.arch_b = ArchBRetriever(
                pg_dsn=cfg.postgres_dsn,
                opensearch_url=cfg.opensearch_url,
                opensearch_index=cfg.opensearch_index,
                qdrant_url=cfg.qdrant_url,
                qdrant_collection=cfg.qdrant_collection,
                rrf_k=cfg.rrf_k,
            )


def create_app(deps: AppDependencies | None = None) -> FastAPI:
    state = deps or AppDependencies()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        if state.arch_b is not None and hasattr(state.arch_b, "aclose"):
            await state.arch_b.aclose()
        if state.arch_a is not None and hasattr(state.arch_a, "close"):
            state.arch_a.close()
        if state.neo4j_client is not None and hasattr(state.neo4j_client, "close"):
            state.neo4j_client.close()

    app = FastAPI(
        title="Vietnamese Legal Data Platform API (DAE1411)",
        description="Compares PostgreSQL All-in-One (Arch A) vs Polyglot Persistence (Arch B) on Tax & E-Invoicing Law.",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.deps = state

    def get_deps() -> AppDependencies:
        if deps is None:
            state.ensure_live()
        return state

    @app.get("/health", response_model=HealthResponse)
    async def health(d: AppDependencies = Depends(get_deps)) -> HealthResponse:
        if deps is not None:
            return HealthResponse(
                status="ok",
                postgres="mock" if d.arch_a is not None else "unavailable",
                opensearch="mock" if d.arch_b is not None else "unavailable",
                qdrant="mock" if d.arch_b is not None else "unavailable",
                neo4j="mock" if d.neo4j_client is not None else "disabled",
            )
        cfg = get_settings()
        pg_status = os_status = qd_status = "error"
        neo_status = "disabled"
        try:
            import psycopg

            with psycopg.connect(cfg.postgres_dsn, connect_timeout=2) as conn:
                conn.execute("SELECT 1")
            pg_status = "ok"
        except Exception as exc:
            pg_status = f"error: {exc.__class__.__name__}"

        async with httpx.AsyncClient(timeout=2.0) as client:
            try:
                r = await client.get(f"{cfg.opensearch_url}/_cluster/health")
                os_status = r.json().get("status", "ok") if r.status_code == 200 else f"http_{r.status_code}"
            except Exception as exc:
                os_status = f"error: {exc.__class__.__name__}"
            try:
                r = await client.get(f"{cfg.qdrant_url}/collections")
                qd_status = "ok" if r.status_code == 200 else f"http_{r.status_code}"
            except Exception as exc:
                qd_status = f"error: {exc.__class__.__name__}"

        if cfg.neo4j_enabled:
            neo_status = "configured"

        overall = "ok" if pg_status == "ok" and os_status in {"ok", "green", "yellow"} and qd_status == "ok" else "degraded"
        return HealthResponse(
            status=overall,
            postgres=pg_status,
            opensearch=os_status,
            qdrant=qd_status,
            neo4j=neo_status,
        )

    @app.post("/search", response_model=SearchResponse)
    async def search(req: SearchRequest, d: AppDependencies = Depends(get_deps)) -> SearchResponse:
        q_vec = None
        if req.mode != SearchMode.BM25:
            q_vec = d.embedder.embed_query(req.query)
        retriever = d.arch_a if req.arch == ArchType.ARCH_A else d.arch_b
        return await retriever.search(
            query=req.query,
            as_of_date=req.as_of_date,
            mode=req.mode,
            top_k=req.top_k,
            query_embedding=q_vec,
            include_synthetic=req.include_synthetic,
        )

    @app.post("/compare", response_model=CompareResponse)
    async def compare(req: SearchRequest, d: AppDependencies = Depends(get_deps)) -> CompareResponse:
        q_vec = None
        if req.mode != SearchMode.BM25:
            q_vec = d.embedder.embed_query(req.query)
        res_a = await d.arch_a.search(
            query=req.query,
            as_of_date=req.as_of_date,
            mode=req.mode,
            top_k=req.top_k,
            query_embedding=q_vec,
            include_synthetic=req.include_synthetic,
        )
        res_b = await d.arch_b.search(
            query=req.query,
            as_of_date=req.as_of_date,
            mode=req.mode,
            top_k=req.top_k,
            query_embedding=q_vec,
            include_synthetic=req.include_synthetic,
        )
        ids_a = {h.version_id for h in res_a.hits}
        ids_b = {h.version_id for h in res_b.hits}
        union = ids_a | ids_b
        inter = sorted(ids_a & ids_b)
        jaccard = (len(inter) / len(union)) if union else 1.0
        return CompareResponse(
            query=req.query,
            as_of_date=req.as_of_date,
            mode=req.mode,
            arch_a=res_a,
            arch_b=res_b,
            overlap_version_ids=inter,
            jaccard_at_k=round(jaccard, 4),
        )

    @app.get("/graph/{doc_number:path}", response_model=GraphLineageResponse)
    async def graph_lineage(
        doc_number: str,
        max_hops: int = Query(default=2, ge=1, le=3),
        engine: str = Query(default="postgres", pattern="^(postgres|neo4j)$"),
        d: AppDependencies = Depends(get_deps),
    ) -> GraphLineageResponse:
        if engine == "neo4j":
            if d.neo4j_client is None:
                raise HTTPException(status_code=503, detail="Neo4j extension is not enabled")
            return d.neo4j_client.get_citation_lineage(doc_number, max_hops=max_hops)
        return d.arch_a.get_citation_lineage(doc_number, max_hops=max_hops)

    return app


app = create_app()
