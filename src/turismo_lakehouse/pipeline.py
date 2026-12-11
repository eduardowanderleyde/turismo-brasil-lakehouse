"""Orquestrador CLI local para executar Bronze -> Silver e emitir metricas JSON."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

from turismo_lakehouse.bronze.anac import ingest_anac_bronze
from turismo_lakehouse.bronze.cadastur import ingest_cadastur_bronze
from turismo_lakehouse.bronze.ibge import ingest_ibge_bronze
from turismo_lakehouse.silver.transform import (
    transform_anac_silver,
    transform_cadastur_silver,
    transform_ibge_silver,
)
from turismo_lakehouse.storage import StorageBackend


def _ibge_row(mun_id: int, nome: str, uf: str, regiao: str) -> dict:
    return {
        "id": mun_id,
        "nome": nome,
        "microrregiao": {"mesorregiao": {"UF": {"sigla": uf, "regiao": {"nome": regiao}}}},
    }


SAMPLE_IBGE_JSON = json.dumps(
    [
        _ibge_row(2611606, "Recife", "PE", "Nordeste"),
        _ibge_row(2607208, "Ipojuca", "PE", "Nordeste"),
        _ibge_row(2927408, "Salvador", "BA", "Nordeste"),
        _ibge_row(4205407, "Florianópolis", "SC", "Sul"),
        _ibge_row(2304400, "Fortaleza", "CE", "Nordeste"),
        _ibge_row(3518800, "Guarulhos", "SP", "Sudeste"),
        _ibge_row(3550308, "São Paulo", "SP", "Sudeste"),
        _ibge_row(5300108, "Brasília", "DF", "Centro-Oeste"),
        _ibge_row(3304557, "Rio de Janeiro", "RJ", "Sudeste"),
    ],
    ensure_ascii=False,
).encode("utf-8")


def run_pipeline(
    partition_date: str | None = None,
    live_ibge: bool = False,
    live_anac: bool = False,
    live_cadastur: bool = False,
    anac_file: Path | None = None,
    cadastur_file: Path | None = None,
) -> list[dict]:
    """Executa ingestao Bronze e transformacao Silver com relatorio de qualidade."""
    dt = partition_date or date.today().isoformat()
    storage = StorageBackend()
    if storage.settings.storage_mode == "local":
        storage.local_path("gold").mkdir(parents=True, exist_ok=True)

    ingest_ibge_bronze(
        storage,
        partition_date=dt,
        payload_override=None if live_ibge else SAMPLE_IBGE_JSON,
    )
    ingest_anac_bronze(
        storage,
        partition_date=dt,
        local_file=anac_file,
        use_live=live_anac,
        use_sample=not live_anac and anac_file is None,
    )
    ingest_cadastur_bronze(
        storage,
        partition_date=dt,
        local_file=cadastur_file,
        use_live=live_cadastur,
        use_sample=not live_cadastur and cadastur_file is None,
    )

    reports = [
        transform_ibge_silver(storage, dt).model_dump(),
        transform_anac_silver(storage, dt).model_dump(),
        transform_cadastur_silver(storage, dt).model_dump(),
    ]
    return reports


def main() -> None:
    parser = argparse.ArgumentParser(description="Executa pipeline Bronze -> Silver")
    parser.add_argument(
        "--date", default=date.today().isoformat(), help="Data da particao YYYY-MM-DD"
    )
    parser.add_argument(
        "--live-ibge", action="store_true", help="Busca municipios reais na API do IBGE"
    )
    parser.add_argument(
        "--live-anac", action="store_true", help="Baixa Dados_Estatisticos.csv oficial da ANAC"
    )
    parser.add_argument(
        "--live-cadastur", action="store_true", help="Baixa CSV oficial do Cadastur (MTur)"
    )
    parser.add_argument(
        "--live-all", action="store_true", help="Executa todas as fontes oficiais ao vivo"
    )
    parser.add_argument("--anac-file", type=Path, default=None, help="CSV local da ANAC")
    parser.add_argument("--cadastur-file", type=Path, default=None, help="CSV local do Cadastur")
    args = parser.parse_args()

    reports = run_pipeline(
        partition_date=args.date,
        live_ibge=args.live_ibge or args.live_all,
        live_anac=args.live_anac or args.live_all,
        live_cadastur=args.live_cadastur or args.live_all,
        anac_file=args.anac_file,
        cadastur_file=args.cadastur_file,
    )
    print(json.dumps(reports, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
