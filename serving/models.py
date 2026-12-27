"""Pydantic schemas for the FastAPI legal retrieval and comparison service."""

from __future__ import annotations

from datetime import date
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class SearchMode(str, Enum):
    BM25 = "bm25"
    VECTOR = "vector"
    HYBRID_NO_TEMPORAL = "hybrid_no_temporal"
    HYBRID_TEMPORAL = "hybrid_temporal"


class ArchType(str, Enum):
    ARCH_A = "arch_a"
    ARCH_B = "arch_b"


class SearchRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=1000)
    as_of_date: date = Field(default_factory=date.today)
    top_k: int = Field(default=10, ge=1, le=100)
    mode: SearchMode = SearchMode.HYBRID_TEMPORAL
    arch: ArchType = ArchType.ARCH_A
    include_synthetic: bool = False


class SearchHit(BaseModel):
    version_id: int
    unit_id: int
    doc_id: int
    doc_number: str
    doc_type: str = ""
    unit_code: str = ""
    unit_label: str = ""
    hierarchy_path: str = ""
    content_text: str = ""
    valid_from: date | None = None
    valid_to: date | None = None
    is_repealed: bool = False
    is_valid_at_query_date: bool = True
    score: float
    lexical_rank: int | None = None
    vector_rank: int | None = None


class LatencyBreakdown(BaseModel):
    total_ms: float
    db_ms: float | None = None
    opensearch_ms: float | None = None
    qdrant_ms: float | None = None
    rrf_ms: float | None = None
    pg_hydrate_ms: float | None = None


class SearchResponse(BaseModel):
    arch: ArchType
    mode: SearchMode
    query: str
    as_of_date: date
    hits: list[SearchHit]
    latency: LatencyBreakdown
    split_brain_detected: bool = False
    missing_in_pg_ids: list[int] = Field(default_factory=list)
    meta: dict[str, Any] = Field(default_factory=dict)


class CompareResponse(BaseModel):
    query: str
    as_of_date: date
    mode: SearchMode
    arch_a: SearchResponse
    arch_b: SearchResponse
    overlap_version_ids: list[int]
    jaccard_at_k: float


class GraphEdge(BaseModel):
    source_doc_number: str
    target_doc_number: str
    relation_type: str
    target_unit_code: str | None = None
    hop: int = 1


class GraphLineageResponse(BaseModel):
    engine: str
    doc_number: str
    max_hops: int
    edges: list[GraphEdge]
    latency_ms: float


class HealthResponse(BaseModel):
    status: str
    postgres: str
    opensearch: str
    qdrant: str
    neo4j: str
