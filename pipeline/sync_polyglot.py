"""Transactional Outbox sync worker for Architecture B (OpenSearch + Qdrant + optional Neo4j)."""

from __future__ import annotations

import argparse
import logging
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Protocol, Sequence

from config import get_settings

logger = logging.getLogger(__name__)

QDRANT_MIN_DATE_INT = 19000101
QDRANT_MAX_DATE_INT = 99991231


def date_to_qdrant_int(d: date | str | None, is_upper: bool = False) -> int:
    """Convert date (or ISO string) to YYYYMMDD integer for Qdrant range payload filters."""
    if d is None:
        return QDRANT_MAX_DATE_INT if is_upper else QDRANT_MIN_DATE_INT
    if isinstance(d, str):
        d = date.fromisoformat(d[:10])
    return d.year * 10000 + d.month * 100 + d.day


def build_opensearch_index_body() -> dict[str, Any]:
    """OpenSearch index mapping with custom Vietnamese legal analyzer and BM25 similarity."""
    return {
        "settings": {
            "index": {
                "number_of_shards": 1,
                "number_of_replicas": 0,
                "refresh_interval": "1s",
            },
            "analysis": {
                "analyzer": {
                    "vi_legal_analyzer": {
                        "type": "custom",
                        "tokenizer": "standard",
                        "filter": ["lowercase", "asciifolding"],
                    },
                    "vi_legal_exact": {
                        "type": "custom",
                        "tokenizer": "standard",
                        "filter": ["lowercase"],
                    },
                }
            },
        },
        "mappings": {
            "properties": {
                "version_id": {"type": "long"},
                "unit_id": {"type": "long"},
                "doc_id": {"type": "long"},
                "doc_number": {"type": "keyword"},
                "unit_code": {"type": "keyword"},
                "unit_label": {"type": "text", "analyzer": "vi_legal_analyzer"},
                "hierarchy_path": {"type": "text", "analyzer": "vi_legal_analyzer"},
                "content_text": {
                    "type": "text",
                    "analyzer": "vi_legal_exact",
                    "similarity": "BM25",
                    "fields": {
                        "folded": {
                            "type": "text",
                            "analyzer": "vi_legal_analyzer",
                            "similarity": "BM25",
                        }
                    },
                },
                "content_segmented": {
                    "type": "text",
                    "analyzer": "vi_legal_exact",
                    "similarity": "BM25",
                    "fields": {
                        "folded": {
                            "type": "text",
                            "analyzer": "vi_legal_analyzer",
                            "similarity": "BM25",
                        }
                    },
                },
                "valid_from": {"type": "date"},
                "valid_to": {"type": "date"},
                "is_repealed": {"type": "boolean"},
                "is_synthetic": {"type": "boolean"},
            }
        },
    }


def ensure_opensearch_index(client: Any, index_name: str, recreate: bool = False) -> None:
    exists = client.indices.exists(index=index_name)
    if exists and recreate:
        client.indices.delete(index=index_name)
        exists = False
    if not exists:
        client.indices.create(index=index_name, body=build_opensearch_index_body())


def ensure_qdrant_collection(
    client: Any,
    collection_name: str,
    embedding_dim: int = 384,
    recreate: bool = False,
) -> None:
    from qdrant_client.models import Distance, HnswConfigDiff, PayloadSchemaType, VectorParams

    exists = client.collection_exists(collection_name)
    if exists and recreate:
        client.delete_collection(collection_name)
        exists = False
    if not exists:
        client.create_collection(
            collection_name=collection_name,
            vectors_config=VectorParams(size=embedding_dim, distance=Distance.COSINE),
            hnsw_config=HnswConfigDiff(m=16, ef_construct=64),
        )
    for field_name, schema in (
        ("valid_from_int", PayloadSchemaType.INTEGER),
        ("valid_to_int", PayloadSchemaType.INTEGER),
        ("is_repealed", PayloadSchemaType.BOOL),
        ("is_synthetic", PayloadSchemaType.BOOL),
        ("doc_id", PayloadSchemaType.INTEGER),
    ):
        try:
            client.create_payload_index(
                collection_name=collection_name,
                field_name=field_name,
                field_schema=schema,
            )
        except Exception:
            # Index may already exist
            pass


# --- Pure protocols so OutboxSyncWorker can be unit-tested offline with fakes ---


@dataclass
class OutboxRow:
    event_id: int
    aggregate_type: str
    aggregate_id: int
    event_type: str
    payload: dict[str, Any]
    attempts: int = 0


class OutboxStoreProtocol(Protocol):
    def fetch_pending(self, sink: str, limit: int, max_attempts: int) -> list[OutboxRow]: ...
    def mark_synced(self, sink: str, event_id: int, synced_at: datetime) -> None: ...
    def mark_failed(self, sink: str, event_id: int, error: str) -> None: ...


class SinkProtocol(Protocol):
    def apply_event(self, event: OutboxRow) -> None: ...


class OpenSearchSink:
    """Applies UNIT_VERSION outbox events to OpenSearch idempotently by version_id."""

    def __init__(self, client: Any, index_name: str, refresh_on_write: bool = False) -> None:
        self.client = client
        self.index_name = index_name
        self.refresh = "true" if refresh_on_write else "false"

    def apply_event(self, event: OutboxRow) -> None:
        p = event.payload
        vid = str(p["version_id"])
        if event.event_type == "UPSERT_VERSION":
            doc = {
                "version_id": int(p["version_id"]),
                "unit_id": int(p["unit_id"]),
                "doc_id": int(p["doc_id"]),
                "doc_number": p.get("doc_number", ""),
                "unit_code": p.get("unit_code", ""),
                "unit_label": p.get("unit_label", ""),
                "hierarchy_path": p.get("hierarchy_path", ""),
                "content_text": p.get("content_text", ""),
                "content_segmented": p.get("content_segmented", ""),
                "valid_from": p.get("valid_from"),
                "valid_to": p.get("valid_to"),
                "is_repealed": bool(p.get("is_repealed", False)),
                "is_synthetic": bool(p.get("is_synthetic", False)),
            }
            self.client.index(index=self.index_name, id=vid, body=doc, refresh=self.refresh)
        elif event.event_type == "CLOSE_VERSION":
            self.client.update(
                index=self.index_name,
                id=vid,
                body={"doc": {"valid_to": p.get("valid_to")}},
                refresh=self.refresh,
            )
        elif event.event_type == "DELETE_VERSION":
            self.client.delete(
                index=self.index_name,
                id=vid,
                ignore=[404],
                refresh=self.refresh,
            )


class QdrantSink:
    """Applies UNIT_VERSION outbox events to Qdrant idempotently by version_id point ID."""

    def __init__(self, client: Any, collection_name: str, wait: bool = True) -> None:
        self.client = client
        self.collection_name = collection_name
        self.wait = wait

    def apply_event(self, event: OutboxRow) -> None:
        from qdrant_client.models import PointIdsList, PointStruct

        p = event.payload
        vid = int(p["version_id"])
        if event.event_type == "UPSERT_VERSION":
            vec = p.get("embedding")
            if vec is None:
                return
            payload = {
                "version_id": vid,
                "unit_id": int(p["unit_id"]),
                "doc_id": int(p["doc_id"]),
                "doc_number": p.get("doc_number", ""),
                "valid_from_int": date_to_qdrant_int(p.get("valid_from"), is_upper=False),
                "valid_to_int": date_to_qdrant_int(p.get("valid_to"), is_upper=True),
                "is_repealed": bool(p.get("is_repealed", False)),
                "is_synthetic": bool(p.get("is_synthetic", False)),
            }
            self.client.upsert(
                collection_name=self.collection_name,
                points=[PointStruct(id=vid, vector=vec, payload=payload)],
                wait=self.wait,
            )
        elif event.event_type == "CLOSE_VERSION":
            self.client.set_payload(
                collection_name=self.collection_name,
                payload={"valid_to_int": date_to_qdrant_int(p.get("valid_to"), is_upper=True)},
                points=[vid],
                wait=self.wait,
            )
        elif event.event_type == "DELETE_VERSION":
            self.client.delete(
                collection_name=self.collection_name,
                points_selector=PointIdsList(points=[vid]),
                wait=self.wait,
            )


class Neo4jSink:
    """Optional sink applying CITATION outbox events to Neo4j."""

    def __init__(self, graph_client: Any) -> None:
        self.graph_client = graph_client

    def apply_event(self, event: OutboxRow) -> None:
        if event.event_type == "UPSERT_CITATION":
            self.graph_client.upsert_citations([event.payload])


class PostgresOutboxStore:
    """PostgreSQL-backed outbox store using FOR UPDATE SKIP LOCKED per sink."""

    _ALLOWED_SINKS = frozenset({"opensearch", "qdrant", "neo4j"})

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def _cols(self, sink: str) -> tuple[str, str, str, str]:
        if sink not in self._ALLOWED_SINKS:
            raise ValueError(f"Unsupported sink: {sink}")
        return (
            f"{sink}_status",
            f"{sink}_synced_at",
            f"{sink}_attempts",
            f"{sink}_error",
        )

    def fetch_pending(self, sink: str, limit: int = 100, max_attempts: int = 5) -> list[OutboxRow]:
        import psycopg
        from psycopg.rows import dict_row

        status_col, _, attempts_col, _ = self._cols(sink)
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    f"""
                    SELECT event_id, aggregate_type, aggregate_id, event_type, payload, {attempts_col} AS attempts
                    FROM outbox_events
                    WHERE {status_col} IN ('PENDING', 'FAILED')
                      AND {attempts_col} < %s
                    ORDER BY event_id ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (max_attempts, limit),
                )
                rows = cur.fetchall()
            conn.commit()
        return [
            OutboxRow(
                event_id=int(r["event_id"]),
                aggregate_type=r["aggregate_type"],
                aggregate_id=int(r["aggregate_id"]),
                event_type=r["event_type"],
                payload=r["payload"],
                attempts=int(r["attempts"]),
            )
            for r in rows
        ]

    def mark_synced(self, sink: str, event_id: int, synced_at: datetime) -> None:
        import psycopg

        status_col, ts_col, attempts_col, err_col = self._cols(sink)
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE outbox_events
                    SET {status_col} = 'SYNCED',
                        {ts_col} = %s,
                        {attempts_col} = {attempts_col} + 1,
                        {err_col} = NULL
                    WHERE event_id = %s
                    """,
                    (synced_at, event_id),
                )
            conn.commit()

    def mark_failed(self, sink: str, event_id: int, error: str) -> None:
        import psycopg

        status_col, _, attempts_col, err_col = self._cols(sink)
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE outbox_events
                    SET {status_col} = 'FAILED',
                        {attempts_col} = {attempts_col} + 1,
                        {err_col} = %s
                    WHERE event_id = %s
                    """,
                    (error[:500], event_id),
                )
            conn.commit()


@dataclass
class SinkBatchResult:
    sink: str
    fetched: int
    synced: int
    failed: int
    elapsed_ms: float


class OutboxSyncWorker:
    """Drains outbox_events independently into OpenSearch, Qdrant, and optional Neo4j."""

    def __init__(
        self,
        store: OutboxStoreProtocol,
        opensearch_sink: SinkProtocol | None = None,
        qdrant_sink: SinkProtocol | None = None,
        neo4j_sink: SinkProtocol | None = None,
        max_attempts: int = 5,
    ) -> None:
        self.store = store
        self.sinks: dict[str, SinkProtocol] = {}
        if opensearch_sink is not None:
            self.sinks["opensearch"] = opensearch_sink
        if qdrant_sink is not None:
            self.sinks["qdrant"] = qdrant_sink
        if neo4j_sink is not None:
            self.sinks["neo4j"] = neo4j_sink
        self.max_attempts = max_attempts

    def sync_sink_batch(
        self,
        sink_name: str,
        limit: int = 100,
        per_event_delay_sec: float = 0.0,
    ) -> SinkBatchResult:
        sink = self.sinks[sink_name]
        t0 = time.perf_counter()
        events = self.store.fetch_pending(sink_name, limit=limit, max_attempts=self.max_attempts)
        synced = 0
        failed = 0
        for ev in events:
            try:
                if per_event_delay_sec > 0:
                    time.sleep(per_event_delay_sec)
                sink.apply_event(ev)
                self.store.mark_synced(sink_name, ev.event_id, datetime.now(timezone.utc))
                synced += 1
            except Exception as exc:  # pragma: no cover - logged & recorded for retry
                logger.warning("Outbox sync failed sink=%s event_id=%s err=%s", sink_name, ev.event_id, exc)
                self.store.mark_failed(sink_name, ev.event_id, str(exc))
                failed += 1
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return SinkBatchResult(
            sink=sink_name,
            fetched=len(events),
            synced=synced,
            failed=failed,
            elapsed_ms=elapsed_ms,
        )

    def drain_all(self, batch_size: int = 100, max_rounds: int = 200) -> dict[str, SinkBatchResult]:
        totals: dict[str, SinkBatchResult] = {}
        for sink_name in self.sinks:
            total_fetched = total_synced = total_failed = 0
            total_ms = 0.0
            for _ in range(max_rounds):
                res = self.sync_sink_batch(sink_name, limit=batch_size)
                total_fetched += res.fetched
                total_synced += res.synced
                total_failed += res.failed
                total_ms += res.elapsed_ms
                if res.fetched == 0 or res.synced == 0:
                    break
            totals[sink_name] = SinkBatchResult(
                sink=sink_name,
                fetched=total_fetched,
                synced=total_synced,
                failed=total_failed,
                elapsed_ms=total_ms,
            )
        return totals


def build_live_worker(refresh_os: bool = False) -> OutboxSyncWorker:
    """Instantiate live worker from environment settings (never called at import time)."""
    from opensearchpy import OpenSearch
    from qdrant_client import QdrantClient

    cfg = get_settings()
    os_client = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    qd_client = QdrantClient(url=cfg.qdrant_url)
    neo_sink = None
    if cfg.neo4j_enabled:
        from serving.graph_neo4j import Neo4jGraphClient

        neo_sink = Neo4jSink(
            Neo4jGraphClient(cfg.neo4j_uri, cfg.neo4j_user, cfg.neo4j_password)
        )
    return OutboxSyncWorker(
        store=PostgresOutboxStore(cfg.postgres_dsn),
        opensearch_sink=OpenSearchSink(os_client, cfg.opensearch_index, refresh_on_write=refresh_os),
        qdrant_sink=QdrantSink(qd_client, cfg.qdrant_collection),
        neo4j_sink=neo_sink,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Drain Architecture B Transactional Outbox")
    parser.add_argument("--drain", action="store_true", help="Drain all pending events and exit")
    parser.add_argument("--batch-size", type=int, default=100)
    args = parser.parse_args()

    worker = build_live_worker(refresh_os=True)
    if args.drain:
        print(worker.drain_all(batch_size=args.batch_size))
    else:
        while True:
            worker.drain_all(batch_size=args.batch_size)
            time.sleep(1.0)


if __name__ == "__main__":
    main()
