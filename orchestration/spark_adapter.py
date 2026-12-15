"""Spark container creation and recovery for independently retryable source stages."""
import json
import logging
import os
import time
from collections.abc import Callable
from uuid import UUID

from bronze.storage import Storage
from silver.profile_report import container_identity, load_request, publish

LOG = logging.getLogger(__name__)


def run_profile_container(pointer: dict, store: Storage, environment: dict[str, str], *, client_factory=None,
                          timeout=7200, poll_interval=2, clock=time.monotonic,
                          sleep=time.sleep) -> dict:
    return _run_stage_container(
        pointer, store, environment, request_loader=load_request, request_field='profile_request_ref',
        job_path='/opt/spark/jobs/source_profile.py', prefix='rag-silver-', stage_label='source-profile',
        client_factory=client_factory, timeout=timeout, poll_interval=poll_interval, clock=clock, sleep=sleep,
    )


def run_lineage_container(pointer: dict, store: Storage, environment: dict[str, str], *, client_factory=None,
                          timeout=7200, poll_interval=2, clock=time.monotonic, sleep=time.sleep) -> dict:
    from silver.lineage_report import load_request as load_lineage_request
    return _run_stage_container(
        pointer, store, environment, request_loader=load_lineage_request, request_field='lineage_request_ref',
        job_path='/opt/spark/jobs/source_lineage.py', prefix='rag-silver-lineage-', stage_label='source-lineage',
        client_factory=client_factory, timeout=timeout, poll_interval=poll_interval, clock=clock, sleep=sleep,
    )


def run_normalize_container(pointer: dict, store: Storage, environment: dict[str, str], *, client_factory=None,
                            timeout=7200, poll_interval=2, clock=time.monotonic, sleep=time.sleep) -> dict:
    from silver.normalize_report import CONTAINER_PREFIX, JOB_PATH, load_request as load_normalize_request

    return _run_stage_container(
        pointer, store, environment, request_loader=load_normalize_request, request_field='normalize_request_ref',
        job_path=JOB_PATH, prefix=CONTAINER_PREFIX, stage_label='normalize-metadata',
        client_factory=client_factory, timeout=timeout, poll_interval=poll_interval, clock=clock, sleep=sleep,
    )


def run_reconcile_container(pointer: dict, store: Storage, environment: dict[str, str], *, client_factory=None,
                            timeout=7200, poll_interval=2, clock=time.monotonic, sleep=time.sleep) -> dict:
    from silver.reconcile_report import CONTAINER_PREFIX, JOB_PATH, STAGE_LABEL, load_request as load_reconcile_request

    return _run_stage_container(
        pointer, store, environment, request_loader=load_reconcile_request, request_field='reconcile_request_ref',
        job_path=JOB_PATH, prefix=CONTAINER_PREFIX, stage_label=STAGE_LABEL,
        client_factory=client_factory, timeout=timeout, poll_interval=poll_interval, clock=clock, sleep=sleep,
    )


def run_relationships_container(pointer: dict, store: Storage, environment: dict[str, str]) -> dict:
    from silver.relationship_report import CONTAINER_PREFIX, JOB_PATH, STAGE_LABEL, load_request as load_edges_request

    return _run_stage_container(
        pointer, store, environment, request_loader=load_edges_request, request_field='relationships_request_ref',
        job_path=JOB_PATH, prefix=CONTAINER_PREFIX, stage_label=STAGE_LABEL,
        client_factory=None, timeout=7200, poll_interval=2, clock=time.monotonic, sleep=time.sleep,
    )


def run_parse_container(pointer: dict, store: Storage, environment: dict[str, str]) -> dict:
    from silver.parse_report import CONTAINER_PREFIX, JOB_PATH, STAGE_LABEL, load_request as load_parse_request

    return _run_stage_container(
        pointer, store, environment, request_loader=load_parse_request, request_field='parse_request_ref',
        job_path=JOB_PATH, prefix=CONTAINER_PREFIX, stage_label=STAGE_LABEL,
        client_factory=None, timeout=7200, poll_interval=2, clock=time.monotonic, sleep=time.sleep,
    )


def _run_stage_container(
    pointer: dict, store: Storage, environment: dict[str, str], *,
    request_loader: Callable, request_field: str, job_path: str, prefix: str, stage_label: str,
    client_factory: Callable | None, timeout: float, poll_interval: float, clock: Callable, sleep: Callable,
) -> dict:
    import docker
    from docker.errors import NotFound

    if timeout <= 0 or poll_interval <= 0:
        raise ValueError('Timeout and poll interval must be positive')
    request_ref = pointer[request_field]
    request, digest = request_loader(store, request_ref)
    if digest != pointer[request_field.removesuffix('_ref') + '_sha256']:
        raise ValueError('Stage request hash differs from the prepared attempt')
    for field in ('execution_id', 'silver_build_id', 'stage_attempt_id', 'spark_image'):
        if request[field] != pointer[field]:
            raise ValueError(f'Stage request does not match the prepared {field}')
    attempt_id = request['stage_attempt_id']
    if str(UUID(attempt_id)) != attempt_id:
        raise ValueError('Noncanonical stage attempt UUID')

    identity = container_identity(request, request_ref, digest, job_path=job_path, prefix=prefix)
    name, command = identity['container_name'], identity['command']
    labels = {'rag-office.stage': stage_label,
              'rag-office.stage-attempt-id': attempt_id,
              'rag-office.execution-id': request['execution_id'],
              'rag-office.request-sha256': digest}
    root = request['output_key']

    def read_observation(filename: str) -> dict | None:
        raw = store.read_optional(f'{root}/{filename}')
        if raw is None:
            return None
        saved = json.loads(raw)
        if (not isinstance(saved, dict)
                or any(saved.get(key) != value for key, value in identity.items())
                or not isinstance(saved.get('container_id'), str) or not saved['container_id']):
            raise ValueError('Saved Docker observation does not match the stage attempt')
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
                raise RuntimeError('Recorded stage container is missing; outcome is unknown') from None
            options = {}
            if stage_label == 'parse-documents' and request['config']['parse_mode'] == 'sample':
                from docker.types import Mount
                from silver.parse_report import MANIFEST_DIR

                # Docker resolves the source on the host, outside the scheduler container.
                options['mounts'] = [Mount(target=MANIFEST_DIR, source=os.environ['RAG_MANIFEST_HOST_DIR'],
                                           type='bind', read_only=True)]
            container = client.containers.create(
                image=request['spark_image'], command=command, name=name,
                labels=labels, environment=environment,
                network=os.getenv('RAG_DOCKER_NETWORK', 'rag-office_default'),
                mem_limit='2g', nano_cpus=2_000_000_000, detach=True, **options,
            )
        container.reload()
        config = container.attrs['Config']
        if (config.get('Cmd') != command or config.get('Image') != request['spark_image']
                or any(container.labels.get(key) != value for key, value in labels.items())
                or (receipt is not None and receipt['container_id'] != container.id)):
            raise RuntimeError('Docker container does not match the stage attempt')

        publish(store, root + '/container.json', {**identity, 'container_id': container.id})
        LOG.info('Following stage attempt %s in Docker container %s', attempt_id, container.id)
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
                LOG.info('Stage attempt %s exited with code %s', attempt_id, outcome['exit_code'])
                return outcome
            if state != 'running':
                raise RuntimeError('Stage container is not running or terminal; inspect its state')
            if clock() >= deadline:
                raise TimeoutError('Stage container is still active; retry must follow the same attempt')
            sleep(poll_interval)
    finally:
        client.close()
