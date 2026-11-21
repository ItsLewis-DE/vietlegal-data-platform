"""Spark container creation and recovery for profiling."""
import json
import logging
import os
import time
from datetime import timedelta
from uuid import UUID

from silver.profile_report import load_request, publish

LOG = logging.getLogger(__name__)


def run_profile_container(pointer, store, environment, *, client_factory=None,
                          timeout=7200, poll_interval=2, clock=time.monotonic,
                          sleep=time.sleep):
    import docker
    from docker.errors import NotFound

    if timeout <= 0 or poll_interval <= 0:
        raise ValueError('Timeout and poll interval must be positive')
    request_ref = pointer['profile_request_ref']
    request, digest = load_request(store, request_ref)
    if digest != pointer['profile_request_sha256']:
        raise ValueError('Profile request hash differs from the prepared attempt')
    for field in ('execution_id', 'silver_build_id', 'stage_attempt_id', 'spark_image'):
        if request[field] != pointer[field]:
            raise ValueError(f'Profile request does not match the prepared {field}')
    attempt_id = request['stage_attempt_id']
    if str(UUID(attempt_id)) != attempt_id:
        raise ValueError('Noncanonical stage attempt UUID')

    name = f'rag-silver-{attempt_id}'
    command = ['/opt/spark/jobs/profile.py', '--request-ref', request_ref,
               '--execution-id', request['execution_id'], '--stage-attempt-id', attempt_id]
    identity = {
        'record_version': 1, 'silver_build_id': request['silver_build_id'],
        'execution_id': request['execution_id'], 'stage_attempt_id': attempt_id,
        'request_ref': request_ref, 'request_sha256': digest,
        'container_name': name, 'image': request['spark_image'], 'command': command,
    }
    labels = {'rag-office.stage': 'source-profile',
              'rag-office.stage-attempt-id': attempt_id,
              'rag-office.execution-id': request['execution_id'],
              'rag-office.request-sha256': digest}
    root = request['output_key']

    def read_observation(filename):
        raw = store.read_optional(f'{root}/{filename}')
        if raw is None:
            return None
        saved = json.loads(raw)
        if (not isinstance(saved, dict)
                or any(saved.get(key) != value for key, value in identity.items())
                or not isinstance(saved.get('container_id'), str) or not saved['container_id']):
            raise ValueError('Saved Docker observation does not match the profile attempt')
        return saved

    receipt = read_observation('container.json')
    outcome = read_observation('container-result.json')
    if outcome is not None:
        if (receipt is None or outcome['container_id'] != receipt['container_id']
                or outcome.get('container_state') not in {'exited', 'dead'}
                or type(outcome.get('exit_code')) is not int):
            raise ValueError('Invalid terminal Docker observation')
        return outcome

    client = (client_factory or docker.from_env)()
    try:
        try:
            container = client.containers.get(receipt['container_id'] if receipt else name)
        except NotFound:
            if receipt is not None:
                raise RuntimeError('Recorded profile container is missing; outcome is unknown') from None
            container = client.containers.create(
                image=request['spark_image'], command=command, name=name,
                labels=labels, environment=environment,
                network=os.getenv('RAG_DOCKER_NETWORK', 'rag-office_default'),
                mem_limit='2g', nano_cpus=2_000_000_000, detach=True,
            )
        container.reload()
        config = container.attrs['Config']
        if (config.get('Cmd') != command or config.get('Image') != request['spark_image']
                or any(container.labels.get(key) != value for key, value in labels.items())
                or (receipt is not None and receipt['container_id'] != container.id)):
            raise RuntimeError('Docker container does not match the profile attempt')

        publish(store, root + '/container.json', {**identity, 'container_id': container.id})
        LOG.info('Following profile attempt %s in Docker container %s', attempt_id, container.id)
        if container.status == 'created':
            container.start()
        deadline = clock() + timeout
        while True:
            container.reload()
            state = container.status
            if state in {'exited', 'dead'}:
                outcome = {**identity, 'container_id': container.id,
                           'container_state': state, 'exit_code': container.attrs['State']['ExitCode']}
                publish(store, root + '/container-result.json', outcome)
                LOG.info('Profile attempt %s exited with code %s', attempt_id, outcome['exit_code'])
                return outcome
            if state != 'running':
                raise RuntimeError('Profile container is not running or terminal; inspect its state')
            if clock() >= deadline:
                raise TimeoutError('Profile container is still active; retry must follow the same attempt')
            sleep(poll_interval)
    finally:
        client.close()


def spark_task(*, task_id: str, job_path: str, request_ref: str, execution_id: str,
               environment: dict | None = None, image: str | None = None,
               minio_conn_id: str = 'minio_silver'):
    from airflow.providers.docker.operators.docker import DockerOperator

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
