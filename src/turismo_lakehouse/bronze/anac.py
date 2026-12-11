"""Ingestao Bronze de dados estatisticos da ANAC."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from turismo_lakehouse.storage import StorageBackend, WriteReceipt

ANAC_ESTATISTICO_URL = (
    "https://sistemas.anac.gov.br/dadosabertos/"
    "Voos%20e%20opera%C3%A7%C3%B5es%20a%C3%A9reas/"
    "Dados%20Estat%C3%ADsticos%20do%20Transporte%20A%C3%A9reo/"
    "Dados_Estatisticos.csv"
)

# Base amostral realista para testes offline / CI sem depender de rede externa
SAMPLE_ANAC_CSV = (
    b"ano;mes;empresa_sigla;origem_icao;destino_icao;"
    b"decolagens;assentos_ofertados;passageiros_pagos\n"
    b"2024;1;AZU;SBGR;SBRF;120;20880;18374\n"
    b"2024;1;GLO;SBSP;SBRF;95;17670;15196\n"
    b"2024;1;TAM;SBBR;SBSV;110;19800;16632\n"
    b"2024;7;AZU;SBGR;SBRF;145;25230;23463\n"
    b"2024;7;GLO;SBRJ;SBFL;88;16368;14403\n"
    b"2025;1;AZU;SBGR;SBRF;150;26100;24012\n"
    b"2025;1;GLO;SBSP;SBRF;112;20832;18748\n"
    b"2025;1;TAM;SBBR;SBSV;125;22500;19800\n"
    b"2025;7;AZU;SBGR;SBRF;170;29580;27805\n"
    b"2025;7;GLO;SBRJ;SBFL;102;18972;17264\n"
    b"2025;7;TAM;SBGR;SBFZ;130;23400;21294\n"
)


@retry(
    reraise=True,
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    retry=retry_if_exception_type(httpx.HTTPError),
)
def download_csv(url: str, timeout_s: float = 60.0) -> bytes:
    """Baixa arquivo CSV da ANAC com retry exponencial."""
    with httpx.Client(timeout=timeout_s, follow_redirects=True) as client:
        response = client.get(url)
        response.raise_for_status()
        return response.content


def ingest_anac_bronze(
    storage: StorageBackend,
    partition_date: str | None = None,
    source_url: str | None = None,
    local_file: Path | None = None,
    use_sample: bool = False,
    use_live: bool = False,
) -> WriteReceipt:
    """Persiste dados brutos da ANAC na camada Bronze de forma idempotente."""
    dt = partition_date or date.today().isoformat()
    if local_file is not None:
        payload = local_file.read_bytes()
        source_ref = str(local_file)
    elif source_url is not None:
        payload = download_csv(source_url, timeout_s=180.0)
        source_ref = source_url
    elif use_live:
        payload = download_csv(ANAC_ESTATISTICO_URL, timeout_s=180.0)
        source_ref = ANAC_ESTATISTICO_URL
    elif use_sample:
        payload = SAMPLE_ANAC_CSV
        source_ref = "sample://anac_demanda"
    else:
        raise ValueError("Informe source_url, local_file, use_live=True ou use_sample=True.")

    key = f"bronze/anac/dt={dt}/anac_demanda.csv"
    return storage.write_bytes_idempotent(
        key=key,
        payload=payload,
        metadata={"source": source_ref, "partition_date": dt},
    )
