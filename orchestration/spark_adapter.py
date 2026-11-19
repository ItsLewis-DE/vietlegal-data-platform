"""Small factory for the standard DockerOperator used by profiling."""
import os
from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator


def spark_task(*, task_id: str, job_path: str, request_ref: str, execution_id: str,
               environment: dict | None = None, image: str | None = None,
               minio_conn_id: str = 'minio_silver'):
    # environment is a standard templated field. Resolve credentials from an
    # Airflow Connection when the task runs, never while parsing the DAG.
    job_environment = {
        'AWS_ACCESS_KEY_ID': '{{ conn.' + minio_conn_id + '.login }}',
        'AWS_SECRET_ACCESS_KEY': '{{ conn.' + minio_conn_id + '.password }}',
        'AWS_DEFAULT_REGION': os.getenv('MINIO_REGION', 'us-east-1'),
        'MINIO_ENDPOINT': os.getenv('MINIO_ENDPOINT', 'http://minio:9000'),
        'MINIO_OPS_BUCKET': os.getenv('MINIO_OPS_BUCKET', 'ops'),
        **(environment or {}),
    }
    return DockerOperator(
        task_id=task_id, image=image or os.getenv('SPARK_IMAGE', 'rag-office-spark:4.1.1'),
        command=[job_path, '--request-ref', request_ref, '--execution-id', execution_id],
        docker_url='unix://var/run/docker.sock', api_version='auto',
        network_mode=os.getenv('RAG_DOCKER_NETWORK', 'rag-office_default'),
        environment=job_environment, mount_tmp_dir=False, mem_limit='2g', cpus=2.0,
        auto_remove='never', container_name=f'rag-silver-{execution_id}',
        labels={'rag-office.stage': 'source-profile'},
        do_xcom_push=False, retries=0, execution_timeout=timedelta(hours=2),
    )
