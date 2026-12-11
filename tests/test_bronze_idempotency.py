"""Testes de idempotencia da camada Bronze com manifestos SHA-256."""

from pathlib import Path

from turismo_lakehouse.bronze.anac import ingest_anac_bronze
from turismo_lakehouse.bronze.ibge import ingest_ibge_bronze
from turismo_lakehouse.config import Settings
from turismo_lakehouse.storage import StorageBackend


def test_bronze_ingestion_is_idempotent(tmp_path: Path) -> None:
    storage = StorageBackend(Settings(storage_mode="local", local_data_dir=tmp_path))

    first = ingest_anac_bronze(storage, partition_date="2026-12-11", use_sample=True)
    second = ingest_anac_bronze(storage, partition_date="2026-12-11", use_sample=True)

    assert first.skipped_unchanged is False
    assert first.bytes_written > 0
    assert second.skipped_unchanged is True
    assert second.bytes_written == 0
    assert first.sha256 == second.sha256


def test_ibge_bronze_writes_manifest(tmp_path: Path) -> None:
    storage = StorageBackend(Settings(storage_mode="local", local_data_dir=tmp_path))
    payload = b'[{"id": 2611606, "nome": "Recife"}]'

    receipt = ingest_ibge_bronze(storage, partition_date="2026-12-11", payload_override=payload)

    assert not receipt.skipped_unchanged
    assert storage.exists("bronze/ibge/dt=2026-12-11/municipios.json")
    assert storage.exists("bronze/ibge/dt=2026-12-11/municipios.json.manifest.json")
