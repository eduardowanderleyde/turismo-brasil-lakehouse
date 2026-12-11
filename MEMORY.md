# Project Memory — Brasil Turismo Lakehouse

## Contexto & Objetivo
Projeto de Engenharia de Dados **end-to-end (R$ 0,00)** focado em um tema positivo e visual: analisar a **conectividade aérea e o crescimento de destinos turísticos no Brasil** cruzando dados oficiais da **ANAC**, **Cadastur (MTur)** e **IBGE**.

- **Autor:** Eduardo Wanderley (`eduardowanderleyde`)
- **Repositório GitHub:** `https://github.com/eduardowanderleyde/turismo-brasil-lakehouse`
- **Stack principal:** Python 3.11, Pydantic, Polars, DuckDB, dbt Core, Apache Airflow, MinIO (S3-compatible), PostgreSQL, Metabase, Streamlit, Plotly, Docker Compose, GitHub Actions, Ruff, Pytest.

## Arquitetura Implementada (Medallion)
1. **Bronze (`src/turismo_lakehouse/bronze/`):**
   - `ibge.py`: API REST oficial de municípios do IBGE (`httpx` + `tenacity` retries).
   - `anac.py`: conectado ao `Dados_Estatisticos.csv` oficial (`sistemas.anac.gov.br/dadosabertos`) via `--live-anac`, com base amostral offline para testes/CI.
   - `cadastur.py`: conectado ao CSV oficial de Meios de Hospedagem (`dados.turismo.gov.br`) via `--live-cadastur`, com base amostral offline.
   - **Idempotência (`storage.py`):** `StorageBackend` abstrai disco local (`STORAGE_MODE=local`) e MinIO/S3 (`STORAGE_MODE=s3`) com manifestos `.manifest.json` e hash SHA-256.

2. **Silver (`src/turismo_lakehouse/silver/` + `contracts.py`):**
   - Contratos estritos com Pydantic (`AnacVooContract`, `CadasturContract`).
   - Suporte aos layouts oficiais (UTF-8 BOM + banner `Atualizado em:` na ANAC, `latin-1` no Cadastur, `RPK/ASK` e filtro `NATUREZA == DOMESTICA`).
   - Registros inválidos vão para `quarantine/<dataset>/dt=<data>/invalid_rows.json` com relatório `QualityReport`.
   - Normalização de texto, mapeamento de categorias Cadastur e deduplicação em Polars gravando Parquet.

3. **Gold (`dbt_project/models/gold/`):**
   - Adapter `dbt-duckdb` gerando `data/gold/turismo_lakehouse.duckdb`.
   - Seed `seed_aeroporto_municipio.csv` para *Entity Resolution* (`codigo_icao <-> codigo_ibge`).
   - Dimensões: `dim_municipio`, `dim_aeroporto`, `dim_tempo`.
   - Fatos & Mart: `fato_fluxo_aereo_mensal` (com `crescimento_yoy` via `LAG()`), `fato_infra_turistica`, `mart_destinos_ascensao`.
   - Testes `dbt`: `unique`, `not_null`, `relationships`, `accepted_values` (17 testes configurados).

4. **Consumo (`app/streamlit_app.py` + `.streamlit/config.toml`):**
   - Relatório executivo contínuo em Streamlit + Plotly (cabeçalho editorial, 4 KPIs, bloco dinâmico *Principais Achados*, 3 seções em cards, Raio-X por Destino com nomes legíveis de cidades, e Base Auditável + download CSV).
   - Pronto para Streamlit Community Cloud via `requirements.txt` e snapshot leve em `assets/gold/*.parquet` (`< 800 KB`).
   - Evidências visuais em `docs/img/` (`dashboard.png`, `raio_x_recife.png`, `demo.gif`).

## Estado Atual & Validações
- `ruff check src tests dags app`: aprovado sem erros.
- `pytest -v`: 8/8 testes aprovados (incluindo layouts oficiais da ANAC e Cadastur).
- `python -m turismo_lakehouse.pipeline --live-all`:
  - IBGE ao vivo: 5.571 lidas → 5.570 válidas → 1 em quarentena.
  - ANAC ao vivo (`Dados_Estatisticos.csv`, 362 MB, voos domésticos `ANO >= 2023`): 94.336 lidas → 74.250 válidas deduplicadas → 0 em quarentena.
  - Cadastur ao vivo (`meio-de-hospedagem-.csv`): 16.012 lidas → 15.948 válidas → 64 em quarentena.
- `seed_aeroporto_municipio.csv`: expandido para **506 aeroportos brasileiros** mapeados ao IBGE.
- `dbt build --profiles-dir .`: 24/24 aprovados (`WARN=0`, `ERROR=0`).
- `dbt docs generate --profiles-dir .`: catálogo gerado.

## Próximos Passos Planejados
1. Publicar o `app/streamlit_app.py` no Streamlit Community Cloud para ter um link clicável no LinkedIn.
2. Capturar print do grafo de linhagem (`dbt docs serve`) e do dashboard para colocar no topo do `README.md` e publicar a análise no LinkedIn/TabNews.
