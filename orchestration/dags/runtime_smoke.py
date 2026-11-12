"""Manual infrastructure check; the Bronze/Silver pipeline belongs to P1-08."""
from datetime import datetime, timedelta, timezone
import os
from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="runtime_smoke",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["runtime", "manual"],
) as dag:
    DockerOperator(
        task_id="spark_local_parquet",
        image=os.environ.get("SPARK_IMAGE", "rag-office-spark:4.1.1"),
        command=["/opt/spark/jobs/runtime_smoke.py"],
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=os.environ.get("RAG_DOCKER_NETWORK", "rag-office_default"),
        mount_tmp_dir=False,
        mem_limit="2g",
        cpus=2.0,
        auto_remove="success",
        labels={"rag-office.stage": "runtime-smoke"},
        do_xcom_push=False,
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )
