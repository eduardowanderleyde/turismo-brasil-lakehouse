# Project Memory — Brasil Turismo Lakehouse

## Contexto & Objetivo
Projeto de Engenharia de Dados **end-to-end (R$ 0,00)** focado em um tema positivo e visual: analisar a **conectividade aérea e o crescimento de destinos turísticos no Brasil** cruzando dados da **ANAC**, **Cadastur (MTur)** e **IBGE**.

- **Autor:** Eduardo Wanderley (`eduardowanderleyde`)
- **Stack principal:** Python 3.11, Pydantic, Polars, DuckDB, dbt Core, Apache Airflow, MinIO (S3-compatible), PostgreSQL, Metabase, Docker Compose, GitHub Actions, Ruff, Pytest.

## Arquitetura Implementada (Medallion)
1. **Bronze (`src/turismo_lakehouse/bronze/`):**
   - `ibge.py`: API REST oficial de municípios do IBGE (`httpx` + `tenacity` retries).
   - `anac.py`: ingestão CSV da ANAC (com base amostral offline para testes/CI).
   - `cadastur.py`: ingestão CSV do Cadastur/MTur (com base amostral offline).
   - **Idempotência (`storage.py`):** `StorageBackend` abstrai disco local (`STORAGE_MODE=local`) e MinIO/S3 (`STORAGE_MODE=s3`) com manifestos `.manifest.json` e hash SHA-256.

2. **Silver (`src/turismo_lakehouse/silver/` + `contracts.py`):**
   - Contratos estritos com Pydantic (`AnacVooContract`, `CadasturContract`).
   - Registros inválidos vão para `quarantine/<dataset>/dt=<data>/invalid_rows.json` com relatório `QualityReport`.
   - Normalização de texto (remoção de acentos/espaços), mapeamento de categorias Cadastur, cálculo de `taxa_ocupacao` e deduplicação em Polars gravando Parquet.

3. **Gold (`dbt_project/models/gold/`):**
   - Adapter `dbt-duckdb` gerando `data/gold/turismo_lakehouse.duckdb`.
   - Seed `seed_aeroporto_municipio.csv` para *Entity Resolution* (`codigo_icao <-> codigo_ibge`).
   - Dimensões: `dim_municipio`, `dim_aeroporto`, `dim_tempo`.
   - Fatos & Mart: `fato_fluxo_aereo_mensal` (com `crescimento_yoy` via `LAG()`), `fato_infra_turistica`, `mart_destinos_ascensao`.
   - Testes `dbt`: `unique`, `not_null`, `relationships`, `accepted_values` (17 testes configurados).

## Estado Atual & Validações
- `ruff check src tests dags`: aprovado sem erros.
- `pytest -v`: 7/7 testes aprovados.
- `python -m turismo_lakehouse.pipeline`: Bronze -> Silver validado.
- `dbt build --profiles-dir .`: 24/24 aprovados (`WARN=0`, `ERROR=0`).
- `dbt docs generate --profiles-dir .`: catálogo gerado.

## Próximos Passos Planejados
1. Escolher o nome final do repositório e subir no GitHub (`eduardowanderleyde`).
2. Conectar os arquivos completos reais da ANAC e do Cadastur e rodar com `--live-ibge`.
3. Criar dashboard leve em Streamlit lendo `turismo_lakehouse.duckdb` para deploy gratuito com link clicável no LinkedIn + capturar print do grafo de linhagem (`dbt docs serve`) para o `README.md`.
