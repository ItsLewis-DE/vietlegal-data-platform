"""DockerOperator with execution-scoped containers and safe task redelivery."""
import os
from datetime import timedelta

from airflow.exceptions import AirflowException
from airflow.providers.docker.operators.docker import DockerOperator
from docker.errors import APIError, NotFound


class ProfileDockerOperator(DockerOperator):
    template_fields = tuple(dict.fromkeys((*DockerOperator.template_fields, 'labels')))

    def execute(self, context):
        # Read credentials in the task process, not in DAG parsing/serialization.
        access = os.environ['MINIO_SILVER_ACCESS_KEY']
        secret = os.environ['MINIO_SILVER_SECRET_KEY']
        self._private_environment.update({
            'AWS_ACCESS_KEY_ID': access, 'AWS_SECRET_ACCESS_KEY': secret,
            'AWS_DEFAULT_REGION': os.getenv('MINIO_REGION', 'us-east-1'),
            'MINIO_ENDPOINT': os.environ['MINIO_ENDPOINT'],
            'MINIO_OPS_BUCKET': os.getenv('MINIO_OPS_BUCKET', 'ops'),
        })
        try:
            existing = self.cli.inspect_container(self.container_name)
        except NotFound:
            try:
                return super().execute(context)
            except APIError as error:
                if error.status_code != 409:
                    raise
                existing = self.cli.inspect_container(self.container_name)
        expected = self.labels or {}
        if any(existing['Config'].get('Labels', {}).get(k) != v for k, v in expected.items()):
            raise AirflowException('Existing container belongs to another profiling request')
        self.container = existing
        state = existing['State']
        if state['Status'] == 'created':
            self.cli.start(existing['Id'])
        elif state['Status'] not in {'running', 'exited', 'dead'}:
            raise AirflowException('Container state requires investigation; no replacement launched')
        if state['Status'] in {'exited', 'dead'}:
            exit_code = state['ExitCode']
        else:
            for chunk in self.cli.attach(existing['Id'], stdout=True, stderr=True, stream=True):
                self.log.info('%s', chunk.decode('utf-8', errors='replace').rstrip())
            exit_code = self.cli.wait(existing['Id'])['StatusCode']
        if exit_code != 0:
            raise AirflowException('Existing profiling container failed; finalize evidence before a new attempt')
        return None


def spark_task(*, task_id: str, job_path: str, request_ref: str, execution_id: str,
               environment: dict | None = None, image: str | None = None):
    return ProfileDockerOperator(
        task_id=task_id, image=image or os.getenv('SPARK_IMAGE', 'rag-office-spark:4.1.1'),
        command=[job_path, '--request-ref', request_ref, '--execution-id', execution_id],
        docker_url='unix://var/run/docker.sock', api_version='auto',
        network_mode=os.getenv('RAG_DOCKER_NETWORK', 'rag-office_default'),
        environment=environment or {}, mount_tmp_dir=False, mem_limit='2g', cpus=2.0,
        auto_remove='never', container_name=f'rag-silver-{execution_id}',
        labels={'rag-office.execution_id': execution_id, 'rag-office.stage': 'source-profile',
                'rag-office.request_ref': request_ref},
        do_xcom_push=False, retries=2, retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(hours=2),
    )
