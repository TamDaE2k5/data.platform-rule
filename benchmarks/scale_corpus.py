"""Scale real ingested corpus with deterministic synthetic rows (is_synthetic=true) for TN2."""

from __future__ import annotations

import argparse
import hashlib
from datetime import date, timedelta

import numpy as np
import psycopg
from opensearchpy import OpenSearch, helpers as os_helpers
from qdrant_client import QdrantClient
from qdrant_client.models import FieldCondition, Filter, MatchValue, PointStruct

from config import get_settings
from pipeline.sync_polyglot import date_to_qdrant_int


def _parse_pg_vec(text: str | list[float]) -> np.ndarray:
    if isinstance(text, list):
        return np.asarray(text, dtype=np.float32)
    return np.fromstring(text.strip("[]"), sep=",", dtype=np.float32)


def cleanup_synthetic() -> None:
    cfg = get_settings()
    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM legal_unit_versions WHERE is_synthetic = TRUE")
            pg_deleted = cur.rowcount
            cur.execute("DELETE FROM legal_units WHERE unit_code LIKE 'synth_%'")
        conn.commit()

    os_client = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    os_client.delete_by_query(
        index=cfg.opensearch_index,
        body={"query": {"term": {"is_synthetic": True}}},
        refresh=True,
    )
    qd_client = QdrantClient(url=cfg.qdrant_url)
    qd_client.delete(
        collection_name=cfg.qdrant_collection,
        points_selector=Filter(
            must=[FieldCondition(key="is_synthetic", match=MatchValue(value=True))]
        ),
        wait=True,
    )
    print(f"Cleaned synthetic rows (pg_versions_deleted={pg_deleted}).")


def scale_to(target_total: int, batch_size: int = 1000, seed: int = 42) -> None:
    cfg = get_settings()
    rng = np.random.default_rng(seed)

    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM legal_unit_versions WHERE is_synthetic = FALSE")
            real_count = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM legal_unit_versions WHERE is_synthetic = TRUE")
            existing_synth = int(cur.fetchone()[0])
            if real_count == 0:
                raise RuntimeError("Cannot scale empty corpus. Run ingestion pipeline first.")

            need = target_total - (real_count + existing_synth)
            if need <= 0:
                print(f"Already at {real_count + existing_synth} rows (>= {target_total}).")
                return

            cur.execute(
                """
                SELECT v.doc_id, d.doc_number, u.unit_label, u.hierarchy_path,
                       v.content_text, v.content_segmented, v.embedding::text
                FROM legal_unit_versions v
                JOIN legal_units u ON u.unit_id = v.unit_id
                JOIN legal_documents d ON d.doc_id = v.doc_id
                WHERE v.is_synthetic = FALSE AND v.embedding IS NOT NULL
                LIMIT 2000
                """
            )
            templates = cur.fetchall()

    os_client = OpenSearch(hosts=[{"host": cfg.opensearch_host, "port": cfg.opensearch_port}], use_ssl=False)
    qd_client = QdrantClient(url=cfg.qdrant_url)

    inserted = 0
    base_date = date(2020, 1, 1)
    with psycopg.connect(cfg.postgres_dsn) as conn:
        while inserted < need:
            chunk = min(batch_size, need - inserted)
            os_actions: list[dict] = []
            qd_points: list[PointStruct] = []

            with conn.cursor() as cur:
                for i in range(chunk):
                    idx = existing_synth + inserted + i
                    tmpl = templates[idx % len(templates)]
                    doc_id, doc_num, label, hpath, txt, seg, vec_raw = tmpl
                    unit_code = f"synth_{idx}"
                    vec = _parse_pg_vec(vec_raw)
                    noise = rng.normal(0.0, 0.03, size=vec.shape).astype(np.float32)
                    noisy = vec + noise
                    norm = float(np.linalg.norm(noisy))
                    if norm > 0:
                        noisy /= norm
                    vec_list = noisy.tolist()

                    vf = base_date + timedelta(days=int(rng.integers(0, 1600)))
                    vt = vf + timedelta(days=int(rng.integers(180, 900))) if (idx % 3 == 0) else None
                    rng_lit = f"[{vf.isoformat()},{vt.isoformat() if vt else ''})"
                    sha = hashlib.sha256(f"{unit_code}:{txt[:64]}".encode()).hexdigest()

                    cur.execute(
                        """
                        INSERT INTO legal_units (doc_id, unit_code, unit_type, unit_label, hierarchy_path, depth, ordinal)
                        VALUES (%s, %s, 'clause', %s, %s, 2, %s)
                        RETURNING unit_id
                        """,
                        (doc_id, unit_code, label, hpath, idx),
                    )
                    unit_id = int(cur.fetchone()[0])

                    vec_lit = "[" + ",".join(f"{x:.6f}" for x in vec_list) + "]"
                    cur.execute(
                        """
                        INSERT INTO legal_unit_versions (
                            unit_id, doc_id, version_no, valid_period, is_repealed, is_synthetic,
                            content_text, content_segmented, embedding, content_sha256
                        )
                        VALUES (%s, %s, 1, %s::daterange, FALSE, TRUE, %s, %s, %s::vector, %s)
                        RETURNING version_id
                        """,
                        (unit_id, doc_id, rng_lit, txt, seg, vec_lit, sha),
                    )
                    vid = int(cur.fetchone()[0])

                    os_actions.append(
                        {
                            "_index": cfg.opensearch_index,
                            "_id": str(vid),
                            "_source": {
                                "version_id": vid,
                                "unit_id": unit_id,
                                "doc_id": int(doc_id),
                                "doc_number": doc_num,
                                "unit_code": unit_code,
                                "unit_label": label,
                                "hierarchy_path": hpath,
                                "content_text": txt,
                                "content_segmented": seg,
                                "valid_from": vf.isoformat(),
                                "valid_to": vt.isoformat() if vt else None,
                                "is_repealed": False,
                                "is_synthetic": True,
                            },
                        }
                    )
                    qd_points.append(
                        PointStruct(
                            id=vid,
                            vector=vec_list,
                            payload={
                                "version_id": vid,
                                "unit_id": unit_id,
                                "doc_id": int(doc_id),
                                "doc_number": doc_num,
                                "valid_from_int": date_to_qdrant_int(vf, is_upper=False),
                                "valid_to_int": date_to_qdrant_int(vt, is_upper=True),
                                "is_repealed": False,
                                "is_synthetic": True,
                            },
                        )
                    )
            conn.commit()
            os_helpers.bulk(os_client, os_actions, refresh=False)
            qd_client.upsert(collection_name=cfg.qdrant_collection, points=qd_points, wait=True)
            inserted += chunk
            print(f"Scaled +{inserted}/{need} synthetic rows...")

    os_client.indices.refresh(index=cfg.opensearch_index)
    print(f"Scale complete: target_total={target_total}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Scale or clean synthetic TN2 benchmark rows.")
    parser.add_argument("--target", type=int, default=0, help="Total desired rows (real + synthetic)")
    parser.add_argument("--cleanup", action="store_true", help="Remove all is_synthetic=true rows")
    args = parser.parse_args()

    if args.cleanup:
        cleanup_synthetic()
    elif args.target > 0:
        scale_to(args.target)
    else:
        parser.error("Provide --target N or --cleanup")


if __name__ == "__main__":
    main()
