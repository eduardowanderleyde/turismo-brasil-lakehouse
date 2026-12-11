"""Contratos de dados (Pydantic) e metricas de observabilidade de qualidade."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator


class AnacVooContract(BaseModel):
    """Contrato estrito para registros da ANAC antes de entrar na camada Silver."""

    ano: int = Field(ge=2000, le=2100)
    mes: int = Field(ge=1, le=12)
    empresa_sigla: str = Field(min_length=2, max_length=10)
    origem_icao: str = Field(min_length=4, max_length=4)
    destino_icao: str = Field(min_length=4, max_length=4)
    decolagens: int = Field(ge=0)
    assentos_ofertados: int = Field(ge=0)
    passageiros_pagos: int = Field(ge=0)

    @field_validator("empresa_sigla", "origem_icao", "destino_icao", mode="before")
    @classmethod
    def upper_strip(cls, value: object) -> str:
        return str(value).strip().upper()


class CadasturContract(BaseModel):
    """Contrato estrito para prestadores turisticos do Cadastur."""

    cnpj_basico: str = Field(min_length=8, max_length=18)
    categoria: Literal["hospedagem", "agencia", "guia", "transporte", "outros"]
    municipio_nome: str = Field(min_length=2)
    uf: str = Field(min_length=2, max_length=2)

    @field_validator("uf", mode="before")
    @classmethod
    def upper_uf(cls, value: object) -> str:
        return str(value).strip().upper()


class QualityReport(BaseModel):
    """Metricas auditaveis de execucao de uma etapa do pipeline."""

    dataset: str
    partition_date: str
    rows_read: int
    rows_valid: int
    rows_quarantined: int
    quarantine_rate: float
    duration_ms: float
