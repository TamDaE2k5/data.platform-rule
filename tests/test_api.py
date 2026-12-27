"""Offline FastAPI TestClient suite with dependency-injected fake retrievers."""

from __future__ import annotations

from datetime import date

from fastapi.testclient import TestClient

from pipeline.embedder import Embedder
from serving.api import AppDependencies, create_app
from serving.models import (
    ArchType,
    GraphEdge,
    GraphLineageResponse,
    LatencyBreakdown,
    SearchHit,
    SearchMode,
    SearchResponse,
)


class FakeRetriever:
    def __init__(self, arch: ArchType, version_ids: list[int]) -> None:
        self.arch = arch
        self.version_ids = version_ids

    async def search(self, query, as_of_date, mode, top_k, query_embedding, include_synthetic):
        hits = [
            SearchHit(
                version_id=vid,
                unit_id=vid * 10,
                doc_id=1,
                doc_number="72/2024/NĐ-CP",
                unit_label=f"Điều {vid}",
                content_text="Chính sách giảm thuế GTGT 8%",
                valid_from=date(2024, 7, 1),
                valid_to=date(2025, 1, 1),
                is_valid_at_query_date=(date(2024, 7, 1) <= as_of_date < date(2025, 1, 1)),
                score=0.9 / idx,
            )
            for idx, vid in enumerate(self.version_ids[:top_k], start=1)
        ]
        return SearchResponse(
            arch=self.arch,
            mode=mode,
            query=query,
            as_of_date=as_of_date,
            hits=hits,
            latency=LatencyBreakdown(total_ms=12.5, db_ms=12.5),
        )

    def get_citation_lineage(self, doc_number: str, max_hops: int = 2) -> GraphLineageResponse:
        return GraphLineageResponse(
            engine="postgres_recursive_cte",
            doc_number=doc_number,
            max_hops=max_hops,
            edges=[
                GraphEdge(
                    source_doc_number=doc_number,
                    target_doc_number="38/2019/QH14",
                    relation_type="BASED_ON",
                    hop=1,
                )
            ],
            latency_ms=1.2,
        )


def _client() -> TestClient:
    deps = AppDependencies(
        arch_a=FakeRetriever(ArchType.ARCH_A, [1, 2, 3]),
        arch_b=FakeRetriever(ArchType.ARCH_B, [2, 3, 4]),
        embedder=Embedder(backend="mock", embedding_dim=16),
    )
    return TestClient(create_app(deps=deps))


def test_health_endpoint():
    r = _client().get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_search_and_compare_endpoints():
    client = _client()
    r = client.post(
        "/search",
        json={
            "query": "giảm thuế GTGT 8%",
            "as_of_date": "2024-08-15",
            "mode": SearchMode.HYBRID_TEMPORAL.value,
            "arch": ArchType.ARCH_A.value,
            "top_k": 3,
        },
    )
    assert r.status_code == 200
    data = r.json()
    assert len(data["hits"]) == 3
    assert data["hits"][0]["is_valid_at_query_date"] is True

    rc = client.post(
        "/compare",
        json={
            "query": "giảm thuế GTGT 8%",
            "as_of_date": "2025-02-01",
            "mode": SearchMode.HYBRID_TEMPORAL.value,
            "top_k": 3,
        },
    )
    assert rc.status_code == 200
    cmp = rc.json()
    assert cmp["overlap_version_ids"] == [2, 3]
    assert cmp["jaccard_at_k"] == 0.5
    assert cmp["arch_a"]["hits"][0]["is_valid_at_query_date"] is False


def test_graph_endpoint():
    client = _client()
    r = client.get("/graph/72/2024/NĐ-CP?max_hops=2&engine=postgres")
    assert r.status_code == 200
    assert r.json()["edges"][0]["target_doc_number"] == "38/2019/QH14"

    r_neo = client.get("/graph/72/2024/NĐ-CP?engine=neo4j")
    assert r_neo.status_code == 503
