"""Atualização diária dos rankings mensais do Autoo."""

import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, Param
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


with DAG(
    dag_id="eng_prd_landing_autoo_emplacamentos",
    schedule="0 6 * * *",
    start_date=datetime(2026, 11, 1, tzinfo=ZoneInfo("America/Sao_Paulo")),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={"reference_month": Param(None, type=["null", "string"], pattern=r"^[0-9]{4}-(0[1-9]|1[0-2])$")},
    tags=["landing", "autoo", "emplacamentos"],
) as dag:
    DockerOperator(
        task_id="publish_ranking",
        image="deltalake-eng-dados-autoo:pilot",
        command=["sh", "-ec", """
run_month() {
    python -m ingestion.sources.autoo_registrations --output-dir /app/landing --publish "$@"
}
if [ -n "$AUTOO_REFERENCE_MONTH" ]; then
    run_month --month "$AUTOO_REFERENCE_MONTH"
else
    months=$(python -c 'from datetime import datetime, timedelta; from zoneinfo import ZoneInfo; today = datetime.now(ZoneInfo("America/Sao_Paulo")).date(); print((today.replace(day=1) - timedelta(days=1)).strftime("%Y-%m"), today.strftime("%Y-%m"))')
    set -- $months
    run_month --month "$1"
    run_month --month "$2" --if-unlisted-skip
fi
"""],
        environment={
            "MINIO_ENDPOINT": "http://minio:9000",
            "AUTOO_REFERENCE_MONTH": "{{ params.reference_month or '' }}",
        },
        private_environment={name: os.environ[name] for name in (
            "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "MINIO_BUCKETS",
            "MINIO_TARGET_BUCKET", "MINIO_LANDING_PREFIX",
        )},
        network_mode=os.environ["AIRFLOW_DOCKER_NETWORK"],
        user=f"{os.environ['PYTHON_RUNNER_UID']}:{os.environ['PYTHON_RUNNER_GID']}",
        mounts=[Mount(source=os.environ["AIRFLOW_LANDING_HOST_PATH"], target="/app/landing", type="bind")],
        mount_tmp_dir=False,
        auto_remove="success",
        execution_timeout=timedelta(minutes=5),
    )
