"""Align eval_questions.json against real ingested PostgreSQL rows -> results/verified_eval_set.json."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from config import PROJECT_ROOT, get_settings


def main() -> None:
    cfg = get_settings()
    eval_path = PROJECT_ROOT / "benchmarks" / "eval_questions.json"
    questions = json.loads(eval_path.read_text(encoding="utf-8"))

    verified: list[dict] = []
    skipped = 0

    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            for q in questions:
                as_of = date.fromisoformat(q["as_of_date"])
                expected_docs = q.get("expected_doc_numbers", [])
                keywords = q.get("expected_keywords", [])
                if not expected_docs:
                    skipped += 1
                    continue

                cur.execute(
                    """
                    SELECT v.version_id, v.unit_id, d.doc_number, u.unit_code, v.content_text
                    FROM legal_unit_versions v
                    JOIN legal_units u ON u.unit_id = v.unit_id
                    JOIN legal_documents d ON d.doc_id = v.doc_id
                    WHERE d.doc_number = ANY(%s)
                      AND v.is_synthetic = FALSE
                      AND v.valid_period @> %s::date
                      AND v.is_repealed = FALSE
                    """,
                    (expected_docs, as_of),
                )
                candidates = cur.fetchall()
                relevant_unit_ids: list[int] = []
                relevant_version_ids: list[int] = []

                for row in candidates:
                    low = row["content_text"].lower()
                    if not keywords or any(kw.lower() in low for kw in keywords):
                        relevant_unit_ids.append(int(row["unit_id"]))
                        relevant_version_ids.append(int(row["version_id"]))

                # Also accept doc-level match if corpus uses concise articles
                if not relevant_version_ids and candidates:
                    relevant_unit_ids = [int(r["unit_id"]) for r in candidates[:5]]
                    relevant_version_ids = [int(r["version_id"]) for r in candidates[:5]]

                if not relevant_version_ids:
                    skipped += 1
                    continue

                verified.append(
                    {
                        **q,
                        "relevant_version_ids": sorted(set(relevant_version_ids)),
                        "relevant_unit_ids": sorted(set(relevant_unit_ids)),
                    }
                )

    out_path = cfg.results_dir / "verified_eval_set.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        json.dumps(
            {
                "total_seed_questions": len(questions),
                "verified_questions": len(verified),
                "skipped_questions": skipped,
                "questions": verified,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"Verified {len(verified)}/{len(questions)} questions -> {out_path} (skipped={skipped})")


if __name__ == "__main__":
    main()
