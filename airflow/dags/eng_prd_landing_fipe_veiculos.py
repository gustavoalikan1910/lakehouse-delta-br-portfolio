"""Backfill diário controlado da FIPE para a landing zone local."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


TIMEZONE = ZoneInfo("America/Sao_Paulo")


def private_environment() -> dict[str, str]:
    names = ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "MINIO_BUCKETS", "MINIO_TARGET_BUCKET", "MINIO_LANDING_PREFIX")
    environment = {name: os.environ[name] for name in names}
    environment["FIPE_API_TOKEN"] = os.getenv("FIPE_API_TOKEN", "")
    return environment


with DAG(
    dag_id="eng_prd_landing_fipe_veiculos",
    description="Reconsulta o catálogo FIPE e avança o backfill de model_years na landing local.",
    schedule="0 23 * * *",
    start_date=datetime(2026, 9, 1, tzinfo=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=15)},
    tags=["eng_prd", "landing", "fipe", "veiculos", "daily", "backfill"],
) as dag:
    DockerOperator(
        task_id="extract_fipe_veiculos",
        image="deltalake-eng-dados-python-runner:latest",
        command=["python", "-m", "ingestion.sources.fipe.veiculos", "--vehicle-type", "cars", "--through", "model_years", "--max-requests", "800"],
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
