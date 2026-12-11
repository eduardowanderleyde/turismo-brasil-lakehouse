"""Abstracao de armazenamento para operar igual em disco local ou MinIO/S3."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import ClientError

from turismo_lakehouse.config import Settings, get_settings


@dataclass(frozen=True)
class WriteReceipt:
    """Comprovante auditavel de escrita idempotente."""

    uri: str
    sha256: str
    bytes_written: int
    skipped_unchanged: bool


class StorageBackend:
    """Le e escreve artefatos no Lakehouse (local ou S3/MinIO) com manifestos SHA-256."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self._s3 = None
        if self.settings.storage_mode == "s3":
            self._s3 = boto3.client(
                "s3",
                endpoint_url=self.settings.s3_endpoint_url,
                aws_access_key_id=self.settings.s3_access_key,
                aws_secret_access_key=self.settings.s3_secret_key,
            )
            self._ensure_bucket()

    def _ensure_bucket(self) -> None:
        assert self._s3 is not None
        try:
            self._s3.head_bucket(Bucket=self.settings.s3_bucket)
        except ClientError:
            self._s3.create_bucket(Bucket=self.settings.s3_bucket)

    @staticmethod
    def compute_sha256(payload: bytes) -> str:
        return hashlib.sha256(payload).hexdigest()

    def local_path(self, key: str) -> Path:
        return self.settings.local_data_dir / key

    def read_bytes(self, key: str) -> bytes:
        if self.settings.storage_mode == "local":
            return self.local_path(key).read_bytes()
        assert self._s3 is not None
        resp = self._s3.get_object(Bucket=self.settings.s3_bucket, Key=key)
        return resp["Body"].read()

    def exists(self, key: str) -> bool:
        if self.settings.storage_mode == "local":
            return self.local_path(key).exists()
        assert self._s3 is not None
        try:
            self._s3.head_object(Bucket=self.settings.s3_bucket, Key=key)
            return True
        except ClientError:
            return False

    def write_bytes_idempotent(
        self,
        key: str,
        payload: bytes,
        metadata: dict[str, Any] | None = None,
    ) -> WriteReceipt:
        """Escreve payload apenas se o hash SHA-256 mudou, garantindo idempotencia."""
        new_hash = self.compute_sha256(payload)
        manifest_key = f"{key}.manifest.json"

        if self.exists(key) and self.exists(manifest_key):
            existing_manifest = json.loads(self.read_bytes(manifest_key).decode("utf-8"))
            if existing_manifest.get("sha256") == new_hash:
                return WriteReceipt(
                    uri=self._format_uri(key),
                    sha256=new_hash,
                    bytes_written=0,
                    skipped_unchanged=True,
                )

        manifest = {
            "key": key,
            "sha256": new_hash,
            "bytes": len(payload),
            "written_at_utc": datetime.now(UTC).isoformat(),
            "metadata": metadata or {},
        }
        manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")

        self._put_raw(key, payload)
        self._put_raw(manifest_key, manifest_bytes)

        return WriteReceipt(
            uri=self._format_uri(key),
            sha256=new_hash,
            bytes_written=len(payload),
            skipped_unchanged=False,
        )

    def _put_raw(self, key: str, payload: bytes) -> None:
        if self.settings.storage_mode == "local":
            path = self.local_path(key)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
            return
        assert self._s3 is not None
        self._s3.put_object(Bucket=self.settings.s3_bucket, Key=key, Body=payload)

    def _format_uri(self, key: str) -> str:
        if self.settings.storage_mode == "local":
            return str(self.local_path(key).resolve())
        return f"s3://{self.settings.s3_bucket}/{key}"
