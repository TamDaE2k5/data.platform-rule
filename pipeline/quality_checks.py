"""Pure data quality check functions + Dagster @asset_check wrappers."""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Sequence

from pipeline.embedder import is_valid_embedding


@dataclass(frozen=True)
class QualityCheckResult:
    name: str
    passed: bool
    summary: str
    metrics: dict[str, Any] = field(default_factory=dict)


def check_missing_effective_dates(
    documents: Sequence[dict[str, Any]],
    max_missing_ratio: float = 0.05,
) -> QualityCheckResult:
    """Verify documents have resolved effective dates (not left 'missing')."""
    total = len(documents)
    if total == 0:
        return QualityCheckResult("missing_effective_dates", True, "no documents", {"total": 0, "missing": 0})
    missing = [
        d.get("doc_number", "<unknown>")
        for d in documents
        if d.get("effective_date") is None or d.get("effective_date_source") == "missing"
    ]
    ratio = len(missing) / total
    passed = ratio <= max_missing_ratio
    return QualityCheckResult(
        name="missing_effective_dates",
        passed=passed,
        summary=f"{len(missing)}/{total} documents missing effective_date ({ratio:.1%})",
        metrics={"total": total, "missing": len(missing), "ratio": ratio, "sample": missing[:10]},
    )


def check_overlapping_valid_periods(versions: Sequence[dict[str, Any]]) -> QualityCheckResult:
    """Detect overlapping half-open [valid_from, valid_to) intervals for the same unit_id."""
    by_unit: dict[Any, list[tuple[date, date | None, Any]]] = {}
    for v in versions:
        uid = v["unit_id"]
        vf = v["valid_from"]
        vt = v.get("valid_to")
        if isinstance(vf, str):
            vf = date.fromisoformat(vf[:10])
        if isinstance(vt, str):
            vt = date.fromisoformat(vt[:10])
        by_unit.setdefault(uid, []).append((vf, vt, v.get("version_id")))

    overlaps: list[dict[str, Any]] = []
    for uid, intervals in by_unit.items():
        intervals.sort(key=lambda item: item[0])
        for i in range(len(intervals) - 1):
            a_from, a_to, a_id = intervals[i]
            b_from, b_to, b_id = intervals[i + 1]
            # Half-open intervals [a_from, a_to) and [b_from, b_to) overlap iff a_to is None or b_from < a_to
            if a_to is None or b_from < a_to:
                overlaps.append(
                    {
                        "unit_id": uid,
                        "version_a": a_id,
                        "period_a": [str(a_from), str(a_to) if a_to else None],
                        "version_b": b_id,
                        "period_b": [str(b_from), str(b_to) if b_to else None],
                    }
                )
    return QualityCheckResult(
        name="overlapping_valid_periods",
        passed=len(overlaps) == 0,
        summary=f"{len(overlaps)} overlapping period pairs detected",
        metrics={"overlap_count": len(overlaps), "sample": overlaps[:10]},
    )


def check_tree_integrity(units: Sequence[dict[str, Any]]) -> QualityCheckResult:
    """Verify every parent reference exists in the same document and depth increases monotonically."""
    by_doc_code: dict[tuple[Any, str], dict[str, Any]] = {}
    for u in units:
        by_doc_code[(u.get("doc_id"), u["unit_code"])] = u

    orphans: list[str] = []
    bad_depth: list[str] = []
    for u in units:
        parent_code = u.get("parent_code")
        if not parent_code:
            continue
        parent = by_doc_code.get((u.get("doc_id"), parent_code))
        if parent is None:
            orphans.append(f"{u.get('doc_id')}:{u['unit_code']}->{parent_code}")
            continue
        if int(u.get("depth", 0)) <= int(parent.get("depth", 0)):
            bad_depth.append(
                f"{u.get('doc_id')}:{u['unit_code']}(d={u.get('depth')})<=parent({parent.get('depth')})"
            )

    passed = len(orphans) == 0 and len(bad_depth) == 0
    return QualityCheckResult(
        name="tree_integrity",
        passed=passed,
        summary=f"orphans={len(orphans)}, bad_depth={len(bad_depth)}",
        metrics={
            "total_units": len(units),
            "orphan_count": len(orphans),
            "bad_depth_count": len(bad_depth),
            "orphans_sample": orphans[:10],
            "bad_depth_sample": bad_depth[:10],
        },
    )


def check_content_and_embedding_validity(
    versions: Sequence[dict[str, Any]],
    expected_dim: int = 384,
) -> QualityCheckResult:
    """Verify non-empty NFC-normalized Vietnamese text and finite non-zero embeddings."""
    empty_text = 0
    non_nfc = 0
    bad_embedding = 0
    for v in versions:
        txt = v.get("content_text") or ""
        if not txt.strip():
            empty_text += 1
        elif txt != unicodedata.normalize("NFC", txt):
            non_nfc += 1
        if "embedding" in v and v["embedding"] is not None:
            if not is_valid_embedding(v["embedding"], expected_dim):
                bad_embedding += 1

    passed = empty_text == 0 and non_nfc == 0 and bad_embedding == 0
    return QualityCheckResult(
        name="content_and_embedding_validity",
        passed=passed,
        summary=f"empty={empty_text}, non_nfc={non_nfc}, bad_emb={bad_embedding}",
        metrics={
            "total": len(versions),
            "empty_text": empty_text,
            "non_nfc": non_nfc,
            "bad_embedding": bad_embedding,
        },
    )


def check_polyglot_sync_parity(
    postgres_count: int,
    opensearch_count: int,
    qdrant_count: int,
) -> QualityCheckResult:
    """Check Architecture B active version count parity against PostgreSQL System of Record."""
    os_diff = opensearch_count - postgres_count
    qd_diff = qdrant_count - postgres_count
    passed = os_diff == 0 and qd_diff == 0
    return QualityCheckResult(
        name="polyglot_sync_parity",
        passed=passed,
        summary=f"pg={postgres_count}, os={opensearch_count} (diff={os_diff}), qdrant={qdrant_count} (diff={qd_diff})",
        metrics={
            "postgres_count": postgres_count,
            "opensearch_count": opensearch_count,
            "qdrant_count": qdrant_count,
            "os_diff": os_diff,
            "qd_diff": qd_diff,
        },
    )
