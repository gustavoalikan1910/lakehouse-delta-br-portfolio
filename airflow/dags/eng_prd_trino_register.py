"""Registra no Trino as tabelas Delta das camadas ativas no Controle de Cargas."""

from __future__ import annotations

import os
from datetime import datetime
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator


TIMEZONE = ZoneInfo("America/Sao_Paulo")


def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variavel obrigatoria ausente: {name}")
    return value


with DAG(
    dag_id="eng_prd_trino_register",
    description="Registra no Trino as tabelas Delta processadas pelo Spark.",
    schedule=None,
    start_date=datetime(2026, 9, 7, tzinfo=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1},
    tags=["eng_prd", "trino", "catalog", "local"],
) as dag:
    DockerOperator(
        task_id="register_active_tables",
        image="deltalake-eng-dados-python-runner:latest",
        command=["python", "-m", "ingestion.local_spark.load_control_trino_register"],
        docker_url="unix://var/run/docker.sock",
        network_mode=required_env("AIRFLOW_DOCKER_NETWORK"),
        user=f"{required_env('PYTHON_RUNNER_UID')}:{required_env('PYTHON_RUNNER_GID')}",
        private_environment={
            "LOAD_CONTROL_API_URL": "http://load-control-api:8010",
            "MINIO_TARGET_BUCKET": required_env("MINIO_TARGET_BUCKET"),
            "TRINO_URL": "http://trino:8080",
            "TRINO_PIPELINE_USER": "load_control_pipeline",
            "TRINO_CATALOG": "lakehouse",
        },
        mount_tmp_dir=False,
        auto_remove="success",
        labels={"com.deltalake-eng-dados.managed-by": "airflow"},
    )
