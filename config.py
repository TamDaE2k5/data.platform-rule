"""Centralized configuration for the Vietnamese Legal Data Platform (DAE1411)."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parent


class Settings(BaseSettings):
    """Typed environment settings shared by pipeline, serving, and benchmarks."""

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # PostgreSQL (Arch A all-in-one & Arch B system of record)
    pg_host: str = "localhost"
    pg_port: int = 5432
    pg_db: str = "legal_platform"
    pg_user: str = "legal"
    pg_password: str = "legal_dev_pw"

    # MinIO (Bronze raw storage)
    minio_endpoint: str = "localhost:9000"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = "minioadmin_pw"
    minio_bucket: str = "legal-bronze"
    minio_secure: bool = False

    # OpenSearch (Arch B lexical BM25)
    opensearch_host: str = "localhost"
    opensearch_port: int = 9200
    opensearch_index: str = "legal_units_v1"

    # Qdrant (Arch B vector HNSW)
    qdrant_host: str = "localhost"
    qdrant_http_port: int = 6333
    qdrant_grpc_port: int = 6334
    qdrant_collection: str = "legal_units_v1"

    # Optional Neo4j (Arch B citation graph)
    neo4j_enabled: bool = False
    neo4j_host: str = "localhost"
    neo4j_http_port: int = 7474
    neo4j_bolt_port: int = 7687
    neo4j_user: str = "neo4j"
    neo4j_password: str = "legal_neo4j_pw"

    # Embedding model
    embedding_model: str = "intfloat/multilingual-e5-small"
    embedding_dim: int = 384
    embedding_backend: Literal["sentence_transformers", "mock"] = "sentence_transformers"
    embedding_batch_size: int = Field(default=32, ge=1, le=256)

    # Retrieval & crawler
    rrf_k: int = Field(default=60, ge=1)
    crawl_rate_limit_sec: float = Field(default=2.5, ge=2.0)
    crawl_user_agent: str = "DAE1411-DataPlatforms-Research/1.0 (+academic-study)"
    max_crawl_docs: int = Field(default=200, ge=1)
    max_crawl_hops: int = Field(default=2, ge=0, le=3)

    # Serving API
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    # Local paths
    data_dir: Path = PROJECT_ROOT / "data"
    results_dir: Path = PROJECT_ROOT / "results"
    sql_dir: Path = PROJECT_ROOT / "sql"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.pg_user}:{self.pg_password}"
            f"@{self.pg_host}:{self.pg_port}/{self.pg_db}"
        )

    @property
    def opensearch_url(self) -> str:
        return f"http://{self.opensearch_host}:{self.opensearch_port}"

    @property
    def qdrant_url(self) -> str:
        return f"http://{self.qdrant_host}:{self.qdrant_http_port}"

    @property
    def neo4j_uri(self) -> str:
        return f"bolt://{self.neo4j_host}:{self.neo4j_bolt_port}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
