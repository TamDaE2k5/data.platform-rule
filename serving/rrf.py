"""Shared mathematical utilities: Reciprocal Rank Fusion (RRF) and half-open temporal checks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Sequence


@dataclass(frozen=True)
class FusedResult:
    doc_id: int
    score: float
    lexical_rank: int | None
    vector_rank: int | None


def reciprocal_rank_fusion(
    lexical_ids: Sequence[int],
    vector_ids: Sequence[int],
    k: int = 60,
    top_k: int = 10,
) -> list[FusedResult]:
    """Combine ranked ID lists with RRF: score(d) = sum(1 / (k + rank_i(d))).

    Matches the exact SQL formula used in Architecture A.
    Ties are broken deterministically by (best rank, doc_id).
    """
    lex_ranks: dict[int, int] = {}
    for idx, item_id in enumerate(lexical_ids, start=1):
        if item_id not in lex_ranks:
            lex_ranks[item_id] = idx

    vec_ranks: dict[int, int] = {}
    for idx, item_id in enumerate(vector_ids, start=1):
        if item_id not in vec_ranks:
            vec_ranks[item_id] = idx

    all_ids = set(lex_ranks) | set(vec_ranks)
    fused: list[FusedResult] = []
    for item_id in all_ids:
        lr = lex_ranks.get(item_id)
        vr = vec_ranks.get(item_id)
        score = (1.0 / (k + lr) if lr is not None else 0.0) + (
            1.0 / (k + vr) if vr is not None else 0.0
        )
        fused.append(FusedResult(doc_id=item_id, score=score, lexical_rank=lr, vector_rank=vr))

    fused.sort(
        key=lambda r: (
            -round(r.score, 12),
            min(r.lexical_rank or 10**9, r.vector_rank or 10**9),
            r.doc_id,
        )
    )
    return fused[:top_k]


def is_valid_at(
    valid_from: date | str | None,
    valid_to: date | str | None,
    as_of_date: date | str,
    is_repealed: bool = False,
) -> bool:
    """Evaluate half-open interval membership: as_of_date in [valid_from, valid_to) and not repealed."""
    if is_repealed:
        return False
    target = date.fromisoformat(as_of_date[:10]) if isinstance(as_of_date, str) else as_of_date
    if valid_from is not None:
        vf = date.fromisoformat(valid_from[:10]) if isinstance(valid_from, str) else valid_from
        if target < vf:
            return False
    if valid_to is not None:
        vt = date.fromisoformat(valid_to[:10]) if isinstance(valid_to, str) else valid_to
        if target >= vt:
            return False
    return True
