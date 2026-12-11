"""Testes de contratos, quarentena e deduplicacao na camada Silver."""

from pathlib import Path

import polars as pl

from turismo_lakehouse.bronze.anac import ingest_anac_bronze
from turismo_lakehouse.bronze.cadastur import ingest_cadastur_bronze
from turismo_lakehouse.bronze.ibge import ingest_ibge_bronze
from turismo_lakehouse.config import Settings
from turismo_lakehouse.pipeline import SAMPLE_IBGE_JSON
from turismo_lakehouse.silver.transform import (
    transform_anac_silver,
    transform_cadastur_silver,
    transform_ibge_silver,
)
from turismo_lakehouse.storage import StorageBackend


def test_anac_silver_quarantines_invalid_rows_and_deduplicates(tmp_path: Path) -> None:
    storage = StorageBackend(Settings(storage_mode="local", local_data_dir=tmp_path))
    csv_file = tmp_path / "anac_dirty.csv"
    csv_file.write_text(
        "\n".join(
            [
                "ano;mes;empresa_sigla;origem_icao;destino_icao;decolagens;assentos_ofertados;passageiros_pagos",
                "2025;1;AZU;SBGR;SBRF;100;20000;18000",
                "2025;1;AZU;SBGR;SBRF;100;20000;18000",  # duplicata exata
                "2025;99;AZU;SBGR;SBRF;100;20000;18000",  # mes invalido -> quarentena
                "2025;2;GLO;SBSP;SBRF;-5;15000;12000",  # decolagens negativas -> quarentena
            ]
        ),
        encoding="utf-8",
    )

    ingest_anac_bronze(storage, partition_date="2026-12-11", local_file=csv_file)
    report = transform_anac_silver(storage, "2026-12-11")

    assert report.rows_read == 4
    assert report.rows_valid == 1
    assert report.rows_quarantined == 2
    assert storage.exists("quarantine/anac/dt=2026-12-11/invalid_rows.json")

    df = pl.read_parquet(tmp_path / "silver/anac/dt=2026-12-11/voos.parquet")
    assert df.height == 1
    assert df["taxa_ocupacao"][0] == 0.9


def test_ibge_and_cadastur_silver_transforms(tmp_path: Path) -> None:
    storage = StorageBackend(Settings(storage_mode="local", local_data_dir=tmp_path))

    ingest_ibge_bronze(storage, partition_date="2026-12-11", payload_override=SAMPLE_IBGE_JSON)
    ingest_cadastur_bronze(storage, partition_date="2026-12-11", use_sample=True)

    ibge_report = transform_ibge_silver(storage, "2026-12-11")
    cadastur_report = transform_cadastur_silver(storage, "2026-12-11")

    assert ibge_report.rows_valid == 9
    assert ibge_report.rows_quarantined == 0
    assert cadastur_report.rows_valid == 10
    assert cadastur_report.rows_quarantined == 0
