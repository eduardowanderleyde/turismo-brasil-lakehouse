"""DAG Airflow orquestrando Bronze -> Silver -> dbt Gold (Star Schema)."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from turismo_lakehouse.bronze.anac import ingest_anac_bronze
from turismo_lakehouse.bronze.cadastur import ingest_cadastur_bronze
from turismo_lakehouse.bronze.ibge import ingest_ibge_bronze
from turismo_lakehouse.silver.transform import (
    transform_anac_silver,
    transform_cadastur_silver,
    transform_ibge_silver,
)
from turismo_lakehouse.storage import StorageBackend

DEFAULT_ARGS = {
    "owner": "eduardo-wanderley",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def _run_bronze_ibge(ds: str) -> None:
    ingest_ibge_bronze(StorageBackend(), partition_date=ds)


def _run_bronze_anac(ds: str) -> None:
    ingest_anac_bronze(StorageBackend(), partition_date=ds, use_sample=True)


def _run_bronze_cadastur(ds: str) -> None:
    ingest_cadastur_bronze(StorageBackend(), partition_date=ds, use_sample=True)


def _run_silver(ds: str) -> None:
    storage = StorageBackend()
    for fn in (transform_ibge_silver, transform_anac_silver, transform_cadastur_silver):
        report = fn(storage, ds)
        print(report.model_dump_json())


with DAG(
    dag_id="brasil_turismo_lakehouse",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="@weekly",
    catchup=False,
    tags=["lakehouse", "medallion", "anac", "cadastur", "ibge", "dbt"],
) as dag:
    t_bronze_ibge = PythonOperator(task_id="bronze_ibge", python_callable=_run_bronze_ibge)
    t_bronze_anac = PythonOperator(task_id="bronze_anac", python_callable=_run_bronze_anac)
    t_bronze_cadastur = PythonOperator(
        task_id="bronze_cadastur", python_callable=_run_bronze_cadastur
    )

    t_silver = PythonOperator(task_id="silver_contracts_and_parquet", python_callable=_run_silver)

    t_dbt_gold = BashOperator(
        task_id="dbt_gold_star_schema",
        bash_command="cd /opt/airflow/dbt_project && dbt seed && dbt build",
    )

    [t_bronze_ibge, t_bronze_anac, t_bronze_cadastur] >> t_silver >> t_dbt_gold
