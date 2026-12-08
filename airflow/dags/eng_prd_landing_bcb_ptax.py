"""Agendamento diário da captura PTAX para a landing zone."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


TIMEZONE = ZoneInfo("America/Sao_Paulo")


def private_environment() -> dict[str, str]:
    names = (
        "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "MINIO_BUCKETS", "MINIO_TARGET_BUCKET",
        "MINIO_LANDING_PREFIX",
    )
    return {name: os.environ[name] for name in names}


with DAG(
    dag_id="eng_prd_landing_bcb_ptax",
    description="Extrai PTAX diariamente e publica na landing zone local.",
    schedule="0 6 * * *",
    start_date=datetime(2026, 8, 28, tzinfo=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["eng_prd", "landing", "bcb", "ptax"],
) as dag:
    DockerOperator(
        task_id="extract_bcb_ptax",
        image="deltalake-eng-dados-python-runner:latest",
        command=["python", "-m", "ingestion.sources.bcb.ptax"],
        docker_url="unix://var/run/docker.sock",
        network_mode=os.environ["AIRFLOW_DOCKER_NETWORK"],
        environment={"LANDING_PATH": "/app/landing", "MINIO_ENDPOINT": "http://minio:9000"},
        private_environment=private_environment(),
        mounts=[Mount(source=os.environ["AIRFLOW_LANDING_HOST_PATH"], target="/app/landing", type="bind")],
        user=f"{os.environ['PYTHON_RUNNER_UID']}:{os.environ['PYTHON_RUNNER_GID']}",
        mount_tmp_dir=False,
        auto_remove="success",
        labels={"com.deltalake-eng-dados.managed-by": "airflow"},
    )
