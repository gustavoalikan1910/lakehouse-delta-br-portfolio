"""Autoloader local: processa as tabelas ativas do Controle de Cargas em micro-lotes."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from docker.types import Mount


TIMEZONE = ZoneInfo("America/Sao_Paulo")


def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variavel obrigatoria ausente: {name}")
    return value


with DAG(
    dag_id="eng_prd_spark_autoloader",
    description="Promove landing para Raw e Raw para Silver com Spark e Delta locais.",
    schedule="30 3-23 * * *",
    start_date=datetime(2026, 9, 7, tzinfo=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["eng_prd", "spark", "delta", "autoloader", "local"],
) as dag:
    process_active_tables = DockerOperator(
        task_id="process_active_tables",
        image=os.getenv("SPARK_PILOT_IMAGE", "deltalake-eng-dados-spark-runner:pilot"),
        command=["load_control_dispatcher.py"],
        docker_url="unix://var/run/docker.sock",
        network_mode=required_env("AIRFLOW_DOCKER_NETWORK"),
        user="1001:1001",
        mounts=[
            Mount(
                source=required_env("AIRFLOW_LANDING_HOST_PATH"),
                target="/opt/delta/landing",
                type="bind",
                read_only=True,
            )
        ],
        private_environment={
            "LOAD_CONTROL_API_URL": "http://load-control-api:8010",
            "LANDING_ROOT": "/opt/delta/landing",
            "MINIO_ENDPOINT": "http://minio:9000",
            "MINIO_ROOT_USER": required_env("MINIO_ROOT_USER"),
            "MINIO_ROOT_PASSWORD": required_env("MINIO_ROOT_PASSWORD"),
            "MINIO_TARGET_BUCKET": required_env("MINIO_TARGET_BUCKET"),
            "SPARK_DRIVER_MEMORY": "4g",
        },
        mount_tmp_dir=False,
        auto_remove="success",
        labels={"com.deltalake-eng-dados.managed-by": "airflow"},
    )

    trigger_trino_register = TriggerDagRunOperator(
        task_id="trigger_trino_register",
        trigger_dag_id="eng_prd_trino_register",
        wait_for_completion=False,
        reset_dag_run=False,
    )

    process_active_tables >> trigger_trino_register
