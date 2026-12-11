"""Transformacoes Bronze -> Silver com contratos Pydantic, quarentena e Parquet."""

from __future__ import annotations

import csv
import io
import json
import time
from typing import Any

import polars as pl
from pydantic import ValidationError

from turismo_lakehouse.contracts import AnacVooContract, CadasturContract, QualityReport
from turismo_lakehouse.silver.normalize import (
    compute_load_factor,
    normalize_cadastur_category,
    normalize_text,
)
from turismo_lakehouse.storage import StorageBackend


def _write_parquet(storage: StorageBackend, key: str, df: pl.DataFrame) -> None:
    buf = io.BytesIO()
    df.write_parquet(buf)
    storage.write_bytes_idempotent(key=key, payload=buf.getvalue())


def _write_quarantine(
    storage: StorageBackend,
    dataset: str,
    dt: str,
    invalid_rows: list[dict[str, Any]],
) -> None:
    if not invalid_rows:
        return
    key = f"quarantine/{dataset}/dt={dt}/invalid_rows.json"
    payload = json.dumps(invalid_rows, ensure_ascii=False, indent=2).encode("utf-8")
    storage.write_bytes_idempotent(key=key, payload=payload)


def transform_ibge_silver(storage: StorageBackend, partition_date: str) -> QualityReport:
    """Normaliza municipios do IBGE da Bronze para Parquet na Silver."""
    t0 = time.perf_counter()
    raw = json.loads(
        storage.read_bytes(f"bronze/ibge/dt={partition_date}/municipios.json").decode("utf-8")
    )

    records: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []

    for row in raw:
        try:
            uf_obj = row["microrregiao"]["mesorregiao"]["UF"]
            records.append(
                {
                    "codigo_ibge": str(row["id"]),
                    "municipio_nome": str(row["nome"]).strip(),
                    "municipio_norm": normalize_text(str(row["nome"])),
                    "uf": str(uf_obj["sigla"]).upper(),
                    "regiao": str(uf_obj["regiao"]["nome"]),
                }
            )
        except (KeyError, TypeError) as exc:
            quarantined.append({"row": row, "error": str(exc)})

    df = pl.DataFrame(records).unique(subset=["codigo_ibge"], keep="last")
    _write_parquet(storage, f"silver/ibge/dt={partition_date}/municipios.parquet", df)
    _write_quarantine(storage, "ibge", partition_date, quarantined)

    total = len(raw)
    elapsed = round((time.perf_counter() - t0) * 1000, 2)
    return QualityReport(
        dataset="ibge",
        partition_date=partition_date,
        rows_read=total,
        rows_valid=df.height,
        rows_quarantined=len(quarantined),
        quarantine_rate=round(len(quarantined) / total, 4) if total else 0.0,
        duration_ms=elapsed,
    )


def transform_anac_silver(storage: StorageBackend, partition_date: str) -> QualityReport:
    """Valida contrato da ANAC, separa quarentena, deduplica e grava Parquet na Silver."""
    t0 = time.perf_counter()
    text = storage.read_bytes(f"bronze/anac/dt={partition_date}/anac_demanda.csv").decode("utf-8")
    reader = csv.DictReader(io.StringIO(text), delimiter=";")

    valid_rows: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    total = 0

    for raw in reader:
        total += 1
        try:
            contract = AnacVooContract.model_validate(raw)
            item = contract.model_dump()
            item["taxa_ocupacao"] = compute_load_factor(
                contract.passageiros_pagos, contract.assentos_ofertados
            )
            valid_rows.append(item)
        except ValidationError as exc:
            quarantined.append({"row": raw, "error": exc.errors()})

    if valid_rows:
        df = pl.DataFrame(valid_rows).unique(
            subset=["ano", "mes", "empresa_sigla", "origem_icao", "destino_icao"],
            keep="last",
        )
    else:
        df = pl.DataFrame(
            schema={
                "ano": pl.Int64,
                "mes": pl.Int64,
                "empresa_sigla": pl.Utf8,
                "origem_icao": pl.Utf8,
                "destino_icao": pl.Utf8,
                "decolagens": pl.Int64,
                "assentos_ofertados": pl.Int64,
                "passageiros_pagos": pl.Int64,
                "taxa_ocupacao": pl.Float64,
            }
        )

    _write_parquet(storage, f"silver/anac/dt={partition_date}/voos.parquet", df)
    _write_quarantine(storage, "anac", partition_date, quarantined)

    elapsed = round((time.perf_counter() - t0) * 1000, 2)
    return QualityReport(
        dataset="anac",
        partition_date=partition_date,
        rows_read=total,
        rows_valid=df.height,
        rows_quarantined=len(quarantined),
        quarantine_rate=round(len(quarantined) / total, 4) if total else 0.0,
        duration_ms=elapsed,
    )


def transform_cadastur_silver(storage: StorageBackend, partition_date: str) -> QualityReport:
    """Normaliza categorias/municipios do Cadastur e grava Parquet na Silver."""
    t0 = time.perf_counter()
    text = storage.read_bytes(f"bronze/cadastur/dt={partition_date}/cadastur.csv").decode("utf-8")
    reader = csv.DictReader(io.StringIO(text), delimiter=";")

    valid_rows: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    total = 0

    for raw in reader:
        total += 1
        try:
            normalized_input = {
                "cnpj_basico": raw.get("cnpj_basico", ""),
                "categoria": normalize_cadastur_category(raw.get("categoria", "")),
                "municipio_nome": raw.get("municipio_nome", ""),
                "uf": raw.get("uf", ""),
            }
            contract = CadasturContract.model_validate(normalized_input)
            item = contract.model_dump()
            item["municipio_norm"] = normalize_text(contract.municipio_nome)
            valid_rows.append(item)
        except ValidationError as exc:
            quarantined.append({"row": raw, "error": exc.errors()})

    if valid_rows:
        df = pl.DataFrame(valid_rows).unique(
            subset=["cnpj_basico", "categoria"],
            keep="last",
        )
    else:
        df = pl.DataFrame(
            schema={
                "cnpj_basico": pl.Utf8,
                "categoria": pl.Utf8,
                "municipio_nome": pl.Utf8,
                "uf": pl.Utf8,
                "municipio_norm": pl.Utf8,
            }
        )

    _write_parquet(storage, f"silver/cadastur/dt={partition_date}/prestadores.parquet", df)
    _write_quarantine(storage, "cadastur", partition_date, quarantined)

    elapsed = round((time.perf_counter() - t0) * 1000, 2)
    return QualityReport(
        dataset="cadastur",
        partition_date=partition_date,
        rows_read=total,
        rows_valid=df.height,
        rows_quarantined=len(quarantined),
        quarantine_rate=round(len(quarantined) / total, 4) if total else 0.0,
        duration_ms=elapsed,
    )
