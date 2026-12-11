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


def _decode_csv_bytes(payload: bytes) -> str:
    """Decodifica CSVs governamentais (UTF-8 com BOM ou Latin-1/CP1252)."""
    try:
        return payload.decode("utf-8-sig")
    except UnicodeDecodeError:
        return payload.decode("latin-1")


def _parse_int(value: object, default: int = 0) -> int:
    if value is None:
        return default
    cleaned = str(value).strip().replace(".", "").replace(",", ".")
    if not cleaned:
        return default
    return int(float(cleaned))


def _parse_float(value: object, default: float = 0.0) -> float:
    if value is None:
        return default
    cleaned = str(value).strip().replace(",", ".")
    if not cleaned:
        return default
    return float(cleaned)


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


def _map_anac_row(raw: dict[str, Any]) -> tuple[dict[str, Any], float]:
    """Suporta tanto o schema simplificado quanto o CSV oficial Dados_Estatisticos.csv."""
    if "EMPRESA_SIGLA" in raw:
        ano = _parse_int(raw.get("ANO"), -1)
        ask = _parse_float(raw.get("ASK"), 0.0)
        rpk = _parse_float(raw.get("RPK"), 0.0)
        mapped = {
            "ano": ano,
            "mes": _parse_int(raw.get("MES"), -1),
            "empresa_sigla": raw.get("EMPRESA_SIGLA", ""),
            "origem_icao": raw.get("AEROPORTO_DE_ORIGEM_SIGLA", ""),
            "destino_icao": raw.get("AEROPORTO_DE_DESTINO_SIGLA", ""),
            "decolagens": _parse_int(raw.get("DECOLAGENS"), 0),
            "assentos_ofertados": _parse_int(raw.get("ASSENTOS_OFERTADOS") or ask, 0),
            "passageiros_pagos": _parse_int(raw.get("PASSAGEIROS_PAGOS"), 0),
        }
        load_factor = round(rpk / ask, 4) if ask > 0 and rpk >= 0 else 0.0
        return mapped, load_factor

    passageiros = _parse_int(raw.get("passageiros_pagos"), 0)
    assentos = _parse_int(raw.get("assentos_ofertados"), 0)
    return raw, compute_load_factor(passageiros, assentos)


def transform_anac_silver(
    storage: StorageBackend,
    partition_date: str,
    min_year: int = 2023,
) -> QualityReport:
    """Valida contrato da ANAC, separa quarentena, deduplica e grava Parquet na Silver."""
    t0 = time.perf_counter()
    text = _decode_csv_bytes(
        storage.read_bytes(f"bronze/anac/dt={partition_date}/anac_demanda.csv")
    )

    # O CSV oficial da ANAC comeca com uma linha de metadado ("Atualizado em: YYYY-MM-DD")
    lines = text.splitlines()
    if lines and lines[0].lower().startswith("atualizado em"):
        text = "\n".join(lines[1:])

    reader = csv.DictReader(io.StringIO(text), delimiter=";")

    valid_rows: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    total = 0

    for raw in reader:
        # Em base oficial completa da ANAC, foca em voos domesticos recentes
        if "EMPRESA_SIGLA" in raw:
            natureza = normalize_text(str(raw.get("NATUREZA", "DOMESTICA")))
            ano_val = _parse_int(raw.get("ANO"), 0)
            if natureza != "DOMESTICA" or ano_val < min_year:
                continue

        total += 1
        try:
            mapped, load_factor = _map_anac_row(raw)
            contract = AnacVooContract.model_validate(mapped)
            item = contract.model_dump()
            item["taxa_ocupacao"] = load_factor
            valid_rows.append(item)
        except (ValidationError, ValueError) as exc:
            err = exc.errors() if isinstance(exc, ValidationError) else str(exc)
            quarantined.append({"row": raw, "error": err})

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


def _map_cadastur_row(raw: dict[str, Any]) -> dict[str, str]:
    """Suporta tanto o schema simplificado quanto o CSV oficial do Cadastur (MTur)."""
    if "Número de Inscrição do CNPJ" in raw or "Município" in raw:
        raw_cat = raw.get("Tipo de Hospedagem") or raw.get("Atividade") or "Meios de Hospedagem"
        return {
            "cnpj_basico": str(raw.get("Número de Inscrição do CNPJ", "")).strip(),
            "categoria": normalize_cadastur_category(str(raw_cat)),
            "municipio_nome": str(raw.get("Município", "")).strip(),
            "uf": str(raw.get("UF", "")).strip(),
        }
    return {
        "cnpj_basico": str(raw.get("cnpj_basico", "")).strip(),
        "categoria": normalize_cadastur_category(str(raw.get("categoria", ""))),
        "municipio_nome": str(raw.get("municipio_nome", "")).strip(),
        "uf": str(raw.get("uf", "")).strip(),
    }


def transform_cadastur_silver(storage: StorageBackend, partition_date: str) -> QualityReport:
    """Normaliza categorias/municipios do Cadastur e grava Parquet na Silver."""
    t0 = time.perf_counter()
    text = _decode_csv_bytes(
        storage.read_bytes(f"bronze/cadastur/dt={partition_date}/cadastur.csv")
    )
    reader = csv.DictReader(io.StringIO(text), delimiter=";")

    valid_rows: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    total = 0

    for raw in reader:
        total += 1
        try:
            normalized_input = _map_cadastur_row(raw)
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
