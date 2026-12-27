"""Immutable Bronze object storage backends (MinIO S3 + local offline backend)."""

from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True)
class StoredArtifact:
    bucket: str
    key: str
    sha256: str
    byte_size: int
    content_type: str


class BronzeStorageProtocol(Protocol):
    def ensure_bucket(self) -> None: ...
    def put_bytes(
        self, key: str, data: bytes, content_type: str = "application/octet-stream"
    ) -> StoredArtifact: ...
    def get_bytes(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...


def compute_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class MinIOBronzeStorage:
    """Stores raw Cong Bao DOCX/PDF/HTML/JSON artifacts immutably in MinIO."""

    def __init__(
        self,
        endpoint: str,
        access_key: str,
        secret_key: str,
        bucket: str = "legal-bronze",
        secure: bool = False,
    ) -> None:
        from minio import Minio

        self.bucket = bucket
        self._client = Minio(
            endpoint=endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=secure,
        )

    def ensure_bucket(self) -> None:
        if not self._client.bucket_exists(self.bucket):
            self._client.make_bucket(self.bucket)

    def exists(self, key: str) -> bool:
        from minio.error import S3Error

        try:
            self._client.stat_object(self.bucket, key)
            return True
        except S3Error as exc:
            if exc.code in {"NoSuchKey", "NoSuchObject", "NotFound"}:
                return False
            raise

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> StoredArtifact:
        self.ensure_bucket()
        digest = compute_sha256(data)
        self._client.put_object(
            bucket_name=self.bucket,
            object_name=key,
            data=io.BytesIO(data),
            length=len(data),
            content_type=content_type,
            metadata={"sha256": digest},
        )
        return StoredArtifact(
            bucket=self.bucket,
            key=key,
            sha256=digest,
            byte_size=len(data),
            content_type=content_type,
        )

    def get_bytes(self, key: str) -> bytes:
        response = self._client.get_object(self.bucket, key)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()


class LocalBronzeStorage:
    """Filesystem-backed Bronze storage for offline tests and air-gapped runs."""

    def __init__(self, root_dir: Path, bucket: str = "legal-bronze") -> None:
        self.root_dir = Path(root_dir)
        self.bucket = bucket

    def _path(self, key: str) -> Path:
        clean = key.lstrip("/")
        return self.root_dir / self.bucket / clean

    def ensure_bucket(self) -> None:
        (self.root_dir / self.bucket).mkdir(parents=True, exist_ok=True)

    def exists(self, key: str) -> bool:
        return self._path(key).exists()

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> StoredArtifact:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return StoredArtifact(
            bucket=self.bucket,
            key=key,
            sha256=compute_sha256(data),
            byte_size=len(data),
            content_type=content_type,
        )

    def get_bytes(self, key: str) -> bytes:
        return self._path(key).read_bytes()
