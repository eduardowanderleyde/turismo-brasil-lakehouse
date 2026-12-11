"""Ingestao Bronze de prestadores turisticos do Cadastur (MTur)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from turismo_lakehouse.bronze.anac import download_csv
from turismo_lakehouse.storage import StorageBackend, WriteReceipt

SAMPLE_CADASTUR_CSV = b"""cnpj_basico;categoria;municipio_nome;uf
11111111;Meios de Hospedagem;Recife;PE
11111112;Agencia de Turismo;Recife;PE
11111113;Guia de Turismo;Recife;PE
11111114;Meios de Hospedagem;Ipojuca;PE
11111115;Meios de Hospedagem;Salvador;BA
11111116;Agencia de Turismo;Salvador;BA
11111117;Meios de Hospedagem;Florianopolis;SC
11111118;Transportadora Turistica;Florianopolis;SC
11111119;Meios de Hospedagem;Fortaleza;CE
11111120;Agencia de Turismo;Fortaleza;CE
"""


def ingest_cadastur_bronze(
    storage: StorageBackend,
    partition_date: str | None = None,
    source_url: str | None = None,
    local_file: Path | None = None,
    use_sample: bool = False,
) -> WriteReceipt:
    """Persiste dados brutos do Cadastur na camada Bronze de forma idempotente."""
    dt = partition_date or date.today().isoformat()
    if local_file is not None:
        payload = local_file.read_bytes()
        source_ref = str(local_file)
    elif source_url is not None:
        payload = download_csv(source_url)
        source_ref = source_url
    elif use_sample:
        payload = SAMPLE_CADASTUR_CSV
        source_ref = "sample://cadastur"
    else:
        raise ValueError("Informe source_url, local_file ou use_sample=True.")

    key = f"bronze/cadastur/dt={dt}/cadastur.csv"
    return storage.write_bytes_idempotent(
        key=key,
        payload=payload,
        metadata={"source": source_ref, "partition_date": dt},
    )
