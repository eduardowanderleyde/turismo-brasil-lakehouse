# Brasil Turismo Lakehouse — Conectividade Aerea & Destinos em Ascensao

Pipeline de Engenharia de Dados **Medallion (Bronze -> Silver -> Gold)** cruzando dados abertos da **ANAC** (fluxo e ocupacao aerea), **Cadastur / MTur** (infraestrutura turistica) e **IBGE** (municipios e regioes).

## Pergunta de Negocio
> *Quais destinos brasileiros mais cresceram em conectividade aerea e ocupacao de passageiros — e onde a infraestrutura turistica (Cadastur) esta acompanhando esse crescimento?*

![Dashboard Brasil Turismo Lakehouse](docs/img/dashboard.png)

## Arquitetura

```mermaid
flowchart LR
    A["ANAC CSV"] --> D["Airflow / CLI (Ingestao Idempotente)"]
    B["Cadastur CSV"] --> D
    C["IBGE API REST"] --> D
    D --> E["Bronze (JSON/CSV + Manifesto SHA-256)"]
    E --> F["Silver (Contratos Pydantic + Quarentena + Parquet)"]
    F --> G["Gold (dbt Core + DuckDB Star Schema)"]
    G --> H["Metabase / Streamlit"]
```

## Diferenciais de Engenharia
- **Idempotencia com Manifesto SHA-256:** re-execucoes sem alteracao de conteudo nao reescrevem nem duplicam particoes (`dt=YYYY-MM-DD`).
- **Contratos de Dados (Pydantic) + Quarentena:** registros invalidos nao quebram o pipeline nem contaminam a Silver — sao isolados em `quarantine/<dataset>/dt=.../invalid_rows.json` com relatorio de qualidade (`QualityReport`).
- **Storage Agnóstico (`StorageBackend`):** mesma base de codigo roda em disco local (`STORAGE_MODE=local`) ou **MinIO/AWS S3** (`STORAGE_MODE=s3`).
- **Entity Resolution (`ICAO <-> IBGE`):** seed `seed_aeroporto_municipio.csv` conecta aeroportos da ANAC aos codigos oficiais do IBGE.
- **Star Schema + Testes no `dbt`:** dimensoes (`dim_municipio`, `dim_aeroporto`, `dim_tempo`), fatos (`fato_fluxo_aereo_mensal` com crescimento YoY, `fato_infra_turistica`) e mart final (`mart_destinos_ascensao`) com testes de `unique`, `not_null`, `relationships` e `accepted_values`.

## Como Rodar Localmente (Zero Docker, R$ 0,00)

```bash
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
pip install -e ".[dev,dbt]"

# 1. Rodar testes unitarios e de contrato
pytest -v

# 2. Executar pipeline Bronze -> Silver (dados amostrais)
python -m turismo_lakehouse.pipeline

# 3. Ou puxando municipios reais da API do IBGE:
python -m turismo_lakehouse.pipeline --live-ibge

# 4. Construir camada Gold + rodar testes dbt + gerar linhagem
cd dbt_project
dbt seed
dbt build
dbt docs generate
```

## Como Rodar com Docker (MinIO + Postgres + Airflow + Metabase)

```bash
cp .env.example .env
docker compose up -d
```
- **Airflow UI:** `http://localhost:8080` (`admin` / `admin`)
- **MinIO Console:** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
- **Metabase:** `http://localhost:3000`
