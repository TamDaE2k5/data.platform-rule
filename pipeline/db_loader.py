"""Transactional PostgreSQL loader for Architecture A & Architecture B outbox emission."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import date
from typing import Any, Sequence

import psycopg
from psycopg.rows import dict_row
from psycopg.types.range import Range

from pipeline.domain_filter import normalize_doc_number
from pipeline.parsers import ParsedDocument, ParsedUnit
from pipeline.storage import StoredArtifact


@dataclass(frozen=True)
class LoadSummary:
    doc_id: int
    doc_number: str
    units_upserted: int
    versions_inserted: int
    amendments_applied: int
    citations_upserted: int
    outbox_events_emitted: int


def _to_pg_daterange(valid_from: date, valid_to: date | None) -> Range:
    if valid_to is not None and valid_to <= valid_from:
        raise ValueError(f"Invalid half-open range: [{valid_from}, {valid_to})")
    return Range(lower=valid_from, upper=valid_to, bounds="[)")


def _vec_literal(vec: Sequence[float] | None) -> str | None:
    if vec is None:
        return None
    return "[" + ",".join(f"{float(x):.7f}" for x in vec) + "]"


class PostgresLegalLoader:
    """Loads parsed legal documents & unit amendments atomically inside 1 ACID transaction."""

    def __init__(self, dsn: str, neo4j_enabled: bool = False) -> None:
        self.dsn = dsn
        self.neo4j_enabled = neo4j_enabled

    def upsert_raw_artifact(
        self,
        conn: psycopg.Connection,
        source_url: str,
        congbao_id: str | None,
        file_format: str,
        stored: StoredArtifact,
        http_status: int = 200,
    ) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw_artifacts (
                    source_url, congbao_id, file_format, minio_bucket, minio_key,
                    sha256, byte_size, http_status
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (sha256) DO UPDATE
                    SET source_url = EXCLUDED.source_url
                RETURNING artifact_id
                """,
                (
                    source_url,
                    congbao_id,
                    file_format,
                    stored.bucket,
                    stored.key,
                    stored.sha256,
                    stored.byte_size,
                    http_status,
                ),
            )
            return int(cur.fetchone()[0])

    def _emit_outbox(
        self,
        cur: psycopg.Cursor,
        aggregate_type: str,
        aggregate_id: int,
        event_type: str,
        payload: dict[str, Any],
    ) -> None:
        neo_status = "PENDING" if self.neo4j_enabled and event_type == "UPSERT_CITATION" else "SKIPPED"
        cur.execute(
            """
            INSERT INTO outbox_events (
                aggregate_type, aggregate_id, event_type, payload,
                opensearch_status, qdrant_status, neo4j_status
            )
            VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s)
            """,
            (
                aggregate_type,
                aggregate_id,
                event_type,
                json.dumps(payload, default=str, ensure_ascii=False),
                "PENDING" if aggregate_type == "UNIT_VERSION" else "SKIPPED",
                "PENDING" if aggregate_type == "UNIT_VERSION" else "SKIPPED",
                neo_status,
            ),
        )

    def apply_document_transactional(
        self,
        parsed: ParsedDocument,
        embeddings: Sequence[Sequence[float] | None],
        artifact_id: int | None = None,
        crawl_hop: int = 0,
        emit_outbox: bool = True,
    ) -> LoadSummary:
        """Upsert document, units, versions, citations, and amendments in 1 ACID transaction."""
        if len(embeddings) != len(parsed.units):
            raise ValueError(
                f"Embeddings count ({len(embeddings)}) != units count ({len(parsed.units)})"
            )

        effective_from = parsed.effective_date or parsed.issued_date or date(2000, 1, 1)
        safe_expiry = (
            parsed.expiry_date
            if (parsed.expiry_date is not None and parsed.expiry_date > effective_from)
            else None
        )
        valid_period = _to_pg_daterange(effective_from, safe_expiry)
        versions_inserted = 0
        amendments_applied = 0
        citations_upserted = 0
        outbox_emitted = 0

        with psycopg.connect(self.dsn) as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                # 1. Upsert legal_documents
                cur.execute(
                    """
                    INSERT INTO legal_documents (
                        doc_number, doc_type, title, issuing_body, signer,
                        issued_date, effective_date, expiry_date, effective_date_source,
                        gazette_number, crawl_hop, source_url, raw_artifact_id, metadata_json,
                        updated_at
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s, %s, %s::jsonb,
                        now()
                    )
                    ON CONFLICT (doc_number) DO UPDATE SET
                        doc_type = EXCLUDED.doc_type,
                        title = EXCLUDED.title,
                        issuing_body = COALESCE(NULLIF(EXCLUDED.issuing_body, ''), legal_documents.issuing_body),
                        signer = COALESCE(NULLIF(EXCLUDED.signer, ''), legal_documents.signer),
                        issued_date = COALESCE(EXCLUDED.issued_date, legal_documents.issued_date),
                        effective_date = COALESCE(EXCLUDED.effective_date, legal_documents.effective_date),
                        expiry_date = COALESCE(EXCLUDED.expiry_date, legal_documents.expiry_date),
                        effective_date_source = EXCLUDED.effective_date_source,
                        gazette_number = COALESCE(NULLIF(EXCLUDED.gazette_number, ''), legal_documents.gazette_number),
                        source_url = COALESCE(NULLIF(EXCLUDED.source_url, ''), legal_documents.source_url),
                        raw_artifact_id = COALESCE(EXCLUDED.raw_artifact_id, legal_documents.raw_artifact_id),
                        metadata_json = legal_documents.metadata_json || EXCLUDED.metadata_json,
                        updated_at = now()
                    RETURNING doc_id
                    """,
                    (
                        parsed.doc_number,
                        parsed.doc_type or "Khác",
                        parsed.title or parsed.doc_number,
                        parsed.issuing_body or None,
                        parsed.signer or None,
                        parsed.issued_date,
                        parsed.effective_date,
                        parsed.expiry_date,
                        parsed.effective_date_source,
                        parsed.gazette_number or None,
                        crawl_hop,
                        parsed.source_url or None,
                        artifact_id,
                        json.dumps(parsed.metadata_json, default=str, ensure_ascii=False),
                    ),
                )
                doc_id = int(cur.fetchone()["doc_id"])

                # 2. Upsert structural units in ordinal order (parents always appear before children)
                code_to_unit_id: dict[str, int] = {}
                for unit, emb in zip(parsed.units, embeddings):
                    parent_id = code_to_unit_id.get(unit.parent_code) if unit.parent_code else None
                    cur.execute(
                        """
                        INSERT INTO legal_units (
                            doc_id, unit_code, parent_unit_id, unit_type,
                            unit_label, hierarchy_path, depth, ordinal
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (doc_id, unit_code) DO UPDATE SET
                            parent_unit_id = EXCLUDED.parent_unit_id,
                            unit_label = EXCLUDED.unit_label,
                            hierarchy_path = EXCLUDED.hierarchy_path,
                            depth = EXCLUDED.depth,
                            ordinal = EXCLUDED.ordinal
                        RETURNING unit_id
                        """,
                        (
                            doc_id,
                            unit.unit_code,
                            parent_id,
                            unit.unit_type,
                            unit.unit_label,
                            unit.hierarchy_path,
                            unit.depth,
                            unit.ordinal,
                        ),
                    )
                    unit_id = int(cur.fetchone()["unit_id"])
                    code_to_unit_id[unit.unit_code] = unit_id

                    # Check idempotency via content_sha256 on same unit
                    cur.execute(
                        """
                        SELECT version_id, content_sha256
                        FROM legal_unit_versions
                        WHERE unit_id = %s AND content_sha256 = %s
                        LIMIT 1
                        """,
                        (unit_id, unit.content_sha256),
                    )
                    if cur.fetchone() is not None:
                        continue

                    cur.execute(
                        "SELECT COALESCE(MAX(version_no), 0) + 1 AS next_v FROM legal_unit_versions WHERE unit_id = %s",
                        (unit_id,),
                    )
                    next_v = int(cur.fetchone()["next_v"])

                    # Avoid overlapping period with any prior version of this same unit
                    cur.execute(
                        """
                        SELECT version_id, valid_period
                        FROM legal_unit_versions
                        WHERE unit_id = %s AND valid_period && %s::daterange
                        """,
                        (unit_id, valid_period),
                    )
                    overlap = cur.fetchall()
                    if overlap:
                        continue

                    emb_lit = _vec_literal(emb)
                    cur.execute(
                        """
                        INSERT INTO legal_unit_versions (
                            unit_id, doc_id, version_no, valid_period, is_repealed,
                            is_synthetic, content_text, content_segmented, embedding,
                            context_json, content_sha256
                        )
                        VALUES (%s, %s, %s, %s::daterange, FALSE, FALSE, %s, %s, %s::vector, %s::jsonb, %s)
                        RETURNING version_id
                        """,
                        (
                            unit_id,
                            doc_id,
                            next_v,
                            valid_period,
                            unit.content_text,
                            unit.content_segmented or unit.content_text,
                            emb_lit,
                            json.dumps(unit.context_json, default=str, ensure_ascii=False),
                            unit.content_sha256,
                        ),
                    )
                    version_id = int(cur.fetchone()["version_id"])
                    versions_inserted += 1

                    if emit_outbox:
                        self._emit_outbox(
                            cur,
                            aggregate_type="UNIT_VERSION",
                            aggregate_id=version_id,
                            event_type="UPSERT_VERSION",
                            payload=self._build_version_payload(
                                version_id=version_id,
                                unit_id=unit_id,
                                doc_id=doc_id,
                                doc_number=parsed.doc_number,
                                unit=unit,
                                valid_from=effective_from,
                                valid_to=safe_expiry,
                                is_repealed=False,
                                embedding=list(emb) if emb is not None else None,
                            ),
                        )
                        outbox_emitted += 1

                # 3. Backfill target_doc_id for any prior citations pointing to this doc_number
                cur.execute(
                    """
                    UPDATE legal_citations
                    SET target_doc_id = %s
                    WHERE target_doc_number = %s AND target_doc_id IS NULL
                    """,
                    (doc_id, parsed.doc_number),
                )

                # 4. Upsert citations
                for cit in parsed.citations:
                    src_num = normalize_doc_number(cit.source_doc_number)
                    tgt_num = normalize_doc_number(cit.target_doc_number)
                    cur.execute(
                        "SELECT doc_id FROM legal_documents WHERE doc_number = %s",
                        (src_num,),
                    )
                    src_row = cur.fetchone()
                    src_id = int(src_row["doc_id"]) if src_row else doc_id

                    cur.execute(
                        "SELECT doc_id FROM legal_documents WHERE doc_number = %s",
                        (tgt_num,),
                    )
                    tgt_row = cur.fetchone()
                    tgt_id = int(tgt_row["doc_id"]) if tgt_row else None

                    cur.execute(
                        """
                        INSERT INTO legal_citations (
                            source_doc_id, target_doc_number, target_doc_id,
                            target_unit_code, relation_type, effective_date,
                            evidence_text, source_origin
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (source_doc_id, target_doc_number, relation_type, COALESCE(target_unit_code, ''))
                        DO UPDATE SET
                            target_doc_id = COALESCE(EXCLUDED.target_doc_id, legal_citations.target_doc_id),
                            effective_date = COALESCE(EXCLUDED.effective_date, legal_citations.effective_date)
                        RETURNING citation_id
                        """,
                        (
                            src_id,
                            tgt_num,
                            tgt_id,
                            cit.target_unit_code,
                            cit.relation_type,
                            parsed.effective_date,
                            cit.evidence_text,
                            cit.source_origin,
                        ),
                    )
                    cit_id = int(cur.fetchone()["citation_id"])
                    citations_upserted += 1
                    if emit_outbox and self.neo4j_enabled:
                        self._emit_outbox(
                            cur,
                            aggregate_type="CITATION",
                            aggregate_id=cit_id,
                            event_type="UPSERT_CITATION",
                            payload={
                                "citation_id": cit_id,
                                "source_doc_number": src_num,
                                "target_doc_number": tgt_num,
                                "relation_type": cit.relation_type,
                                "target_unit_code": cit.target_unit_code,
                                "effective_date": str(parsed.effective_date) if parsed.effective_date else None,
                            },
                        )
                        outbox_emitted += 1

                # 5. Apply explicit repeal / document-level replace timestamps to known existing target units
                for amend in parsed.amendments:
                    if amend.effective_date is None:
                        continue
                    if amend.action_type == "REPEAL" and amend.target_unit_code:
                        cur.execute(
                            """
                            SELECT v.version_id, v.unit_id, lower(v.valid_period) AS valid_from
                            FROM legal_unit_versions v
                            JOIN legal_units u ON u.unit_id = v.unit_id
                            JOIN legal_documents d ON d.doc_id = v.doc_id
                            WHERE d.doc_number = %s AND u.unit_code = %s
                              AND upper_inf(v.valid_period)
                              AND lower(v.valid_period) < %s
                            LIMIT 1
                            """,
                            (amend.target_doc_number, amend.target_unit_code, amend.effective_date),
                        )
                        targets = cur.fetchall()
                    elif amend.action_type == "REPLACE" and not amend.target_unit_code:
                        cur.execute(
                            """
                            SELECT v.version_id, v.unit_id, lower(v.valid_period) AS valid_from
                            FROM legal_unit_versions v
                            JOIN legal_documents d ON d.doc_id = v.doc_id
                            WHERE d.doc_number = %s
                              AND upper_inf(v.valid_period)
                              AND lower(v.valid_period) < %s
                            """,
                            (amend.target_doc_number, amend.effective_date),
                        )
                        targets = cur.fetchall()
                    else:
                        continue

                    for target in targets:
                        old_vid = int(target["version_id"])
                        new_closed = _to_pg_daterange(target["valid_from"], amend.effective_date)
                        cur.execute(
                            """
                            UPDATE legal_unit_versions
                            SET valid_period = %s::daterange, amended_by_doc_id = %s
                            WHERE version_id = %s
                            """,
                            (new_closed, doc_id, old_vid),
                        )
                        cur.execute(
                            """
                            INSERT INTO legal_amendments (
                                amending_doc_id, target_unit_id, old_version_id,
                                action_type, effective_date
                            )
                            VALUES (%s, %s, %s, %s, %s)
                            """,
                            (doc_id, int(target["unit_id"]), old_vid, amend.action_type, amend.effective_date),
                        )
                        amendments_applied += 1
                        if emit_outbox:
                            self._emit_outbox(
                                cur,
                                aggregate_type="UNIT_VERSION",
                                aggregate_id=old_vid,
                                event_type="CLOSE_VERSION",
                                payload={
                                    "version_id": old_vid,
                                    "valid_to": str(amend.effective_date),
                                    "amended_by_doc_id": doc_id,
                                },
                            )
                            outbox_emitted += 1

            conn.commit()

        return LoadSummary(
            doc_id=doc_id,
            doc_number=parsed.doc_number,
            units_upserted=len(parsed.units),
            versions_inserted=versions_inserted,
            amendments_applied=amendments_applied,
            citations_upserted=citations_upserted,
            outbox_events_emitted=outbox_emitted,
        )

    def apply_amendment_batch(
        self,
        amending_doc_number: str,
        amending_title: str,
        effective_date: date,
        patches: Sequence[dict[str, Any]],
        emit_outbox: bool = True,
    ) -> dict[str, Any]:
        """Atomically close N old versions and insert N new versions (used by TN3 benchmark).

        Each patch dict contains:
          unit_id, doc_id, doc_number, unit_label, hierarchy_path,
          content_text, content_segmented, embedding, context_json
        """
        new_version_ids: list[int] = []
        closed_version_ids: list[int] = []
        emitted_event_ids: list[int] = []

        with psycopg.connect(self.dsn) as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    INSERT INTO legal_documents (
                        doc_number, doc_type, title, issuing_body,
                        issued_date, effective_date, effective_date_source,
                        status, updated_at
                    )
                    VALUES (%s, 'Thông tư', %s, 'BỘ TÀI CHÍNH', %s, %s, 'metadata', 'ACTIVE', now())
                    ON CONFLICT (doc_number) DO UPDATE SET
                        title = EXCLUDED.title,
                        effective_date = EXCLUDED.effective_date,
                        updated_at = now()
                    RETURNING doc_id
                    """,
                    (amending_doc_number, amending_title, effective_date, effective_date),
                )
                amending_doc_id = int(cur.fetchone()["doc_id"])

                for patch in patches:
                    unit_id = int(patch["unit_id"])
                    cur.execute(
                        """
                        SELECT version_id, version_no, lower(valid_period) AS valid_from, upper(valid_period) AS valid_to
                        FROM legal_unit_versions
                        WHERE unit_id = %s
                          AND valid_period @> %s::date
                          AND is_repealed = FALSE
                        ORDER BY version_no DESC
                        LIMIT 1
                        """,
                        (unit_id, effective_date),
                    )
                    old_row = cur.fetchone()
                    if not old_row:
                        continue
                    old_vid = int(old_row["version_id"])
                    old_from: date = old_row["valid_from"]
                    old_to: date | None = old_row["valid_to"]
                    if old_from >= effective_date:
                        continue

                    closed_range = _to_pg_daterange(old_from, effective_date)
                    new_range = _to_pg_daterange(effective_date, old_to)
                    new_vno = int(old_row["version_no"]) + 1
                    sha = hashlib.sha256(patch["content_text"].encode("utf-8")).hexdigest()

                    cur.execute(
                        """
                        UPDATE legal_unit_versions
                        SET valid_period = %s::daterange, amended_by_doc_id = %s
                        WHERE version_id = %s
                        """,
                        (closed_range, amending_doc_id, old_vid),
                    )
                    closed_version_ids.append(old_vid)

                    cur.execute(
                        """
                        INSERT INTO legal_unit_versions (
                            unit_id, doc_id, version_no, amended_by_doc_id,
                            valid_period, is_repealed, is_synthetic,
                            content_text, content_segmented, embedding,
                            context_json, content_sha256
                        )
                        VALUES (%s, %s, %s, %s, %s::daterange, FALSE, FALSE, %s, %s, %s::vector, %s::jsonb, %s)
                        RETURNING version_id
                        """,
                        (
                            unit_id,
                            int(patch["doc_id"]),
                            new_vno,
                            amending_doc_id,
                            new_range,
                            patch["content_text"],
                            patch["content_segmented"],
                            _vec_literal(patch["embedding"]),
                            json.dumps(patch.get("context_json", {}), default=str, ensure_ascii=False),
                            sha,
                        ),
                    )
                    new_vid = int(cur.fetchone()["version_id"])
                    new_version_ids.append(new_vid)

                    cur.execute(
                        """
                        INSERT INTO legal_amendments (
                            amending_doc_id, target_unit_id, old_version_id,
                            new_version_id, action_type, effective_date
                        )
                        VALUES (%s, %s, %s, %s, 'AMEND', %s)
                        """,
                        (amending_doc_id, unit_id, old_vid, new_vid, effective_date),
                    )

                    if emit_outbox:
                        cur.execute(
                            """
                            INSERT INTO outbox_events (
                                aggregate_type, aggregate_id, event_type, payload,
                                opensearch_status, qdrant_status, neo4j_status
                            )
                            VALUES ('UNIT_VERSION', %s, 'CLOSE_VERSION', %s::jsonb, 'PENDING', 'PENDING', 'SKIPPED')
                            RETURNING event_id
                            """,
                            (
                                old_vid,
                                json.dumps(
                                    {
                                        "version_id": old_vid,
                                        "valid_to": str(effective_date),
                                        "amended_by_doc_id": amending_doc_id,
                                    }
                                ),
                            ),
                        )
                        emitted_event_ids.append(int(cur.fetchone()["event_id"]))

                        cur.execute(
                            """
                            INSERT INTO outbox_events (
                                aggregate_type, aggregate_id, event_type, payload,
                                opensearch_status, qdrant_status, neo4j_status
                            )
                            VALUES ('UNIT_VERSION', %s, 'UPSERT_VERSION', %s::jsonb, 'PENDING', 'PENDING', 'SKIPPED')
                            RETURNING event_id
                            """,
                            (
                                new_vid,
                                json.dumps(
                                    {
                                        "version_id": new_vid,
                                        "unit_id": unit_id,
                                        "doc_id": int(patch["doc_id"]),
                                        "doc_number": patch["doc_number"],
                                        "unit_label": patch["unit_label"],
                                        "hierarchy_path": patch["hierarchy_path"],
                                        "content_text": patch["content_text"],
                                        "content_segmented": patch["content_segmented"],
                                        "valid_from": str(effective_date),
                                        "valid_to": str(old_to) if old_to else None,
                                        "is_repealed": False,
                                        "is_synthetic": False,
                                        "embedding": list(patch["embedding"]),
                                    },
                                    ensure_ascii=False,
                                ),
                            ),
                        )
                        emitted_event_ids.append(int(cur.fetchone()["event_id"]))

            conn.commit()

        return {
            "amending_doc_id": amending_doc_id,
            "closed_version_ids": closed_version_ids,
            "new_version_ids": new_version_ids,
            "emitted_event_ids": emitted_event_ids,
        }

    @staticmethod
    def _build_version_payload(
        version_id: int,
        unit_id: int,
        doc_id: int,
        doc_number: str,
        unit: ParsedUnit,
        valid_from: date,
        valid_to: date | None,
        is_repealed: bool,
        embedding: list[float] | None,
    ) -> dict[str, Any]:
        return {
            "version_id": version_id,
            "unit_id": unit_id,
            "doc_id": doc_id,
            "doc_number": doc_number,
            "unit_code": unit.unit_code,
            "unit_label": unit.unit_label,
            "hierarchy_path": unit.hierarchy_path,
            "content_text": unit.content_text,
            "content_segmented": unit.content_segmented or unit.content_text,
            "valid_from": str(valid_from),
            "valid_to": str(valid_to) if valid_to else None,
            "is_repealed": is_repealed,
            "is_synthetic": False,
            "embedding": embedding,
        }
