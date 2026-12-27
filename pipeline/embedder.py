"""CPU-safe embedding wrapper with lazy HuggingFace loading and explicit mock tagging."""

from __future__ import annotations

import hashlib
import math
from typing import Sequence

import numpy as np

from pipeline.parsers import segment_vietnamese


def _deterministic_mock_vector(text: str, dim: int) -> list[float]:
    """Deterministic unit-norm vector strictly for offline unit tests (never for benchmarks)."""
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    seed = int.from_bytes(digest[:8], "little")
    rng = np.random.default_rng(seed)
    vec = rng.standard_normal(dim).astype(np.float32)
    norm = float(np.linalg.norm(vec))
    if norm > 0:
        vec /= norm
    return vec.tolist()


class Embedder:
    """Lazy-loading embedding encoder supporting E5, BKAI Vietnamese Bi-Encoder, and test mock."""

    def __init__(
        self,
        model_name: str = "intfloat/multilingual-e5-small",
        embedding_dim: int = 384,
        backend: str = "sentence_transformers",
        batch_size: int = 32,
    ) -> None:
        self.model_name = model_name
        self.embedding_dim = embedding_dim
        self.backend = backend
        self.batch_size = batch_size
        self._model = None

    @property
    def is_mock(self) -> bool:
        return self.backend == "mock"

    @property
    def _uses_e5_prefix(self) -> bool:
        return "e5" in self.model_name.lower()

    @property
    def _uses_pyvi_segmentation(self) -> bool:
        return "vietnamese-bi-encoder" in self.model_name.lower()

    def _ensure_model(self):
        if self.backend != "sentence_transformers":
            raise RuntimeError(f"Unsupported backend for neural load: {self.backend}")
        if self._model is None:
            from sentence_transformers import SentenceTransformer

            self._model = SentenceTransformer(self.model_name, device="cpu")
        return self._model

    def _format_text(self, text: str, is_query: bool) -> str:
        t = (text or "").strip()
        if self._uses_pyvi_segmentation:
            t = segment_vietnamese(t)
        if self._uses_e5_prefix:
            prefix = "query: " if is_query else "passage: "
            return f"{prefix}{t}"
        return t

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        if self.is_mock:
            return [_deterministic_mock_vector(t, self.embedding_dim) for t in texts]
        model = self._ensure_model()
        prepared = [self._format_text(t, is_query=False) for t in texts]
        vecs = model.encode(
            prepared,
            batch_size=self.batch_size,
            normalize_embeddings=True,
            show_progress_bar=False,
        )
        return [np.asarray(v, dtype=np.float32).tolist() for v in vecs]

    def embed_query(self, query: str) -> list[float]:
        if self.is_mock:
            return _deterministic_mock_vector(query, self.embedding_dim)
        model = self._ensure_model()
        prepared = self._format_text(query, is_query=True)
        vec = model.encode(
            [prepared],
            batch_size=1,
            normalize_embeddings=True,
            show_progress_bar=False,
        )[0]
        return np.asarray(vec, dtype=np.float32).tolist()


def is_valid_embedding(vec: Sequence[float] | None, expected_dim: int) -> bool:
    """Validate finite, non-zero embedding of the expected dimension."""
    if vec is None or len(vec) != expected_dim:
        return False
    sq_sum = 0.0
    for x in vec:
        if x is None or not math.isfinite(float(x)):
            return False
        sq_sum += float(x) * float(x)
    return sq_sum > 1e-8
