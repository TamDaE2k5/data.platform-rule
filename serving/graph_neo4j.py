"""Optional Neo4j citation graph extension (Docker Compose profile: graph)."""

from __future__ import annotations

import time
from typing import Any, Sequence

from serving.models import GraphEdge, GraphLineageResponse

ALLOWED_REL_TYPES = frozenset(
    {"AMENDS", "REPEALS", "REPLACES", "GUIDES", "BASED_ON", "CITES", "CONSOLIDATES"}
)


class Neo4jGraphClient:
    """Manages LegalDocument citation graph in Neo4j for comparison against Postgres Recursive CTE."""

    def __init__(self, uri: str, user: str, password: str) -> None:
        from neo4j import GraphDatabase

        self._driver = GraphDatabase.driver(uri, auth=(user, password))

    def close(self) -> None:
        self._driver.close()

    def ensure_constraints(self) -> None:
        with self._driver.session() as session:
            session.run(
                "CREATE CONSTRAINT legal_doc_number_unique IF NOT EXISTS "
                "FOR (d:LegalDocument) REQUIRE d.doc_number IS UNIQUE"
            )

    def upsert_citations(self, edges: Sequence[dict[str, Any]]) -> int:
        """Batch upsert citation edges grouped by relation_type (Cypher requires static rel types)."""
        grouped: dict[str, list[dict[str, Any]]] = {}
        for edge in edges:
            rel = str(edge.get("relation_type", "CITES")).upper()
            if rel not in ALLOWED_REL_TYPES:
                rel = "CITES"
            grouped.setdefault(rel, []).append(
                {
                    "src": edge["source_doc_number"],
                    "tgt": edge["target_doc_number"],
                    "unit_code": edge.get("target_unit_code"),
                    "effective_date": edge.get("effective_date"),
                }
            )

        total = 0
        with self._driver.session() as session:
            for rel, batch in grouped.items():
                query = f"""
                UNWIND $rows AS row
                MERGE (s:LegalDocument {{doc_number: row.src}})
                MERGE (t:LegalDocument {{doc_number: row.tgt}})
                MERGE (s)-[r:{rel} {{target_unit_code: coalesce(row.unit_code, '')}}]->(t)
                SET r.effective_date = row.effective_date
                """
                session.run(query, rows=batch)
                total += len(batch)
        return total

    def get_citation_lineage(self, doc_number: str, max_hops: int = 2) -> GraphLineageResponse:
        safe_hops = max(1, min(int(max_hops), 4))
        rel_union = "|".join(sorted(ALLOWED_REL_TYPES))
        cypher = f"""
        MATCH p = (start:LegalDocument {{doc_number: $doc_number}})-[:{rel_union}*1..{safe_hops}]->(end_doc:LegalDocument)
        UNWIND relationships(p) AS r
        WITH DISTINCT startNode(r).doc_number AS src, endNode(r).doc_number AS tgt,
             type(r) AS rel, r.target_unit_code AS unit_code, length(p) AS hop
        RETURN src, tgt, rel, unit_code, min(hop) AS min_hop
        ORDER BY min_hop ASC, src ASC, tgt ASC
        LIMIT 200
        """
        t0 = time.perf_counter()
        with self._driver.session() as session:
            rows = list(session.run(cypher, doc_number=doc_number))
        ms = (time.perf_counter() - t0) * 1000.0
        edges = [
            GraphEdge(
                source_doc_number=r["src"],
                target_doc_number=r["tgt"],
                relation_type=r["rel"],
                target_unit_code=r["unit_code"] or None,
                hop=int(r["min_hop"]),
            )
            for r in rows
        ]
        return GraphLineageResponse(
            engine="neo4j_cypher",
            doc_number=doc_number,
            max_hops=safe_hops,
            edges=edges,
            latency_ms=round(ms, 3),
        )
