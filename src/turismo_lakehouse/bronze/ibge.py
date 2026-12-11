"""Ingestao Bronze da API oficial de Localidades do IBGE."""

from __future__ import annotations

import json
from datetime import date

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from turismo_lakehouse.storage import StorageBackend, WriteReceipt

IBGE_MUNICIPIOS_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"


@retry(
    reraise=True,
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    retry=retry_if_exception_type(httpx.HTTPError),
)
def fetch_ibge_municipios(timeout_s: float = 30.0) -> bytes:
    """Busca todos os municipios brasileiros na API REST do IBGE."""
    with httpx.Client(timeout=timeout_s) as client:
        response = client.get(IBGE_MUNICIPIOS_URL)
        response.raise_for_status()
        # Valida que e JSON valido antes de persistir na Bronze
        parsed = response.json()
        if not isinstance(parsed, list) or len(parsed) == 0:
            raise ValueError("Resposta inesperada da API do IBGE: lista vazia.")
        return json.dumps(parsed, ensure_ascii=False).encode("utf-8")


def ingest_ibge_bronze(
    storage: StorageBackend,
    partition_date: str | None = None,
    payload_override: bytes | None = None,
) -> WriteReceipt:
    """Persiste municipios do IBGE na camada Bronze de forma idempotente."""
    dt = partition_date or date.today().isoformat()
    payload = payload_override if payload_override is not None else fetch_ibge_municipios()
    key = f"bronze/ibge/dt={dt}/municipios.json"
    return storage.write_bytes_idempotent(
        key=key,
        payload=payload,
        metadata={"source": IBGE_MUNICIPIOS_URL, "partition_date": dt},
    )
