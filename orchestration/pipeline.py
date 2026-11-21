from dataclasses import asdict
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import boto3
from botocore.config import Config

from bronze.download import download_ingestion
from bronze.plan import plan_ingestion
from bronze.source import RUN_PATTERN, load_config, pin_source
from bronze.storage import Storage
from silver.builds import BuildCatalog, InvalidTransition
from silver.db import connect_catalog
from silver.identity import canonical_bytes, make_build_spec
from silver.lookup import lookup_build
from orchestration.requests import RequestStore
from silver.jobs.profile import settings as profile_settings
from silver.profile_report import load_request, publish
from silver.stage_attempts import StageAttemptCatalog

ROOT = Path(os.getenv('RAG_APP_ROOT', Path(__file__).resolve().parents[1]))


def storage(role: str, bucket: str) -> Storage:
    access = os.environ[f'MINIO_{role}_ACCESS_KEY']
    secret = os.environ[f'MINIO_{role}_SECRET_KEY']
    client = boto3.client(
        's3', endpoint_url=os.environ['MINIO_ENDPOINT'],
        aws_access_key_id=access, aws_secret_access_key=secret,
        region_name=os.getenv('MINIO_REGION', 'us-east-1'),
        config=Config(signature_version='s3v4', s3={'addressing_style': 'path'},
                      connect_timeout=10, read_timeout=60,
                      retries={'mode': 'standard', 'max_attempts': 3}),
    )
    return Storage(client, bucket=bucket, runs_prefix=os.getenv('MINIO_RUNS_PREFIX', 'runs'))


def stores():
    bronze = storage('BRONZE', os.getenv('MINIO_BUCKET', 'bronze'))
    ops = storage('SILVER', os.getenv('MINIO_OPS_BUCKET', 'ops'))
    return bronze, RequestStore(ops)


def read_uri(store: Storage, ref: str) -> bytes:
    parts = urlsplit(ref)
    if (parts.scheme != 's3' or parts.netloc != store.bucket or parts.query
            or parts.fragment or parts.username or not parts.path.removeprefix('/')):
        raise ValueError('Unexpected object reference')
    return store.read_bytes(parts.path.removeprefix('/'))


def prepare_run(dag_id: str, dag_run_id: str, conf: dict) -> dict:
    allowed = {'bronze_run_id', 'max_attempts', 'max_concurrent_files', 'max_attempts_per_file'}
    if set(conf) - allowed:
        raise ValueError('Unsupported DAG configuration fields')
    for key in allowed - {'bronze_run_id'}:
        if key in conf and (type(conf[key]) is not int or conf[key] < 1):
            raise ValueError(f'{key} must be a positive integer')
    run_key = hashlib.sha256(canonical_bytes([dag_id, dag_run_id])).hexdigest()
    _, requests = stores()
    context = requests.get_or_create(f'orchestration/{run_key}/context.json', lambda: {
        'dag_id': dag_id, 'airflow_dag_run_id': dag_run_id,
        'request_root': f'orchestration/{run_key}', 'settings': conf,
        'bronze_run_id': f'airflow-{run_key[:32]}',
        'source_config': asdict(load_config(ROOT / 'configs/bronze-source.yaml')),
    })
    if context['settings'] != conf:
        raise ValueError('DAG configuration changed for an existing run')
    # JSON serialization turns config tuples into lists.
    return {key: context[key] for key in ('request_root', 'bronze_run_id', 'airflow_dag_run_id')}


def context_for(pointer: dict):
    bronze, requests = stores()
    context = requests.read(pointer['request_root'] + '/context.json')
    if context is None:
        raise ValueError('Durable DAG context is missing')
    return bronze, requests, context


def pin(pointer: dict) -> dict:
    from bronze.source import SourceConfig
    bronze, _, context = context_for(pointer)
    config = context['source_config']
    pin_source(SourceConfig.from_mapping(config), run_id=context['bronze_run_id'], store=bronze)
    return pointer


def plan(pointer: dict) -> dict:
    bronze, _, context = context_for(pointer)
    run_id = context['bronze_run_id']
    settings = context['settings']
    plan_ingestion(run_id=run_id, store=bronze,
                    max_concurrent_files=settings.get('max_concurrent_files', 1),
                    max_attempts_per_file=settings.get('max_attempts_per_file', 3))
    return pointer


def download(pointer: dict) -> dict:
    bronze, requests, context = context_for(pointer)
    run_id = context['bronze_run_id']

    def receive():
        result = download_ingestion(run_id=run_id, store=bronze)

        if result.get('status') != 'VERIFIED':
            raise RuntimeError(
                'Bronze download FAILED; inspect evidence/checks for this run'
            )

        return {
            'bronze_run_id': run_id,
            'plan_ref': result['plan_ref'],
            'report_ref': result['report_ref'],
        }

    saved = requests.get_or_create(
        context['request_root'] + '/bronze-result.json',
        receive,
    )
    return {**pointer, **saved}


def prepare_build(pointer: dict) -> dict:
    """Persist one build execution request before calling the catalog.

    Redelivery reads the same UUID after a lost MinIO or PostgreSQL response.
    Stage attempts are allocated by the profile task in the next phase.
    The existing DAG continues to use catalog_decision during the transition.
    """
    bronze, requests, context = context_for(pointer)
    frozen = requests.read(context['request_root'] + '/bronze-result.json')
    if frozen is None:
        raise ValueError('Verified Bronze result is missing')
    plan_raw = read_uri(bronze, frozen['plan_ref'])
    report_raw = read_uri(bronze, frozen['report_ref'])
    source_plan = json.loads(plan_raw)
    result = {**json.loads(report_raw), 'report_ref': frozen['report_ref']}
    plan_sha256 = hashlib.sha256(plan_raw).hexdigest()
    if (result.get('run_id') != context['bronze_run_id']
            or result.get('plan_ref') != frozen['plan_ref']
            or result.get('plan_sha256') != plan_sha256):
        raise ValueError('Bronze report does not match the selected run and plan')
    source_lock_key = bronze.key(context['bronze_run_id'], 'source-lock.json')
    source_lock_sha256 = hashlib.sha256(bronze.read_bytes(source_lock_key)).hexdigest()
    if result.get('source_lock_sha256') != source_lock_sha256:
        raise ValueError('Bronze report does not match the stored source lock')
    checks_key = bronze.key(context['bronze_run_id'], 'evidence/file-checks.json')
    checks_sha256 = hashlib.sha256(bronze.read_bytes(checks_key)).hexdigest()

    code_paths = {
        'profile': 'silver/jobs/profile.py',
        'report_io': 'silver/profile_report.py',
        'entrypoint': 'orchestration/jobs/profile.py',
        'identity': 'silver/identity.py',
        'catalog': 'silver/builds.py',
        'stage_catalog': 'silver/stage_attempts.py',
        'lookup': 'silver/lookup.py',
        'orchestration': 'orchestration/pipeline.py',
    }
    source_files = {name: ROOT / path for name, path in code_paths.items()}
    code = {name: {'path': code_paths[name], 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
            for name, path in source_files.items()}
    config = profile_settings()
    dependencies = {name: version(name) for name in ('rag-office', 'boto3', 'psycopg2-binary')}
    dependencies['pyspark'] = '4.1.1'
    spec = make_build_spec(download_result=result, source_plan=source_plan,
                           source_files=source_files, config=config, dependencies=dependencies)
    bucket = source_plan['storage']['bucket']
    measured = {(item['config'], item['split'], item['source_path']): item for item in result['files']}
    inputs = {name: [] for name in config['key_columns']}
    for item in source_plan['files']:
        measurement = measured[(item['config'], item['split'], item['source_path'])]
        inputs[item['config']].append({
            'ref': f"s3://{bucket}/{item['storage_path']}", 'config': item['config'],
            'split': item['split'], 'source_path': item['source_path'],
            'sha256': measurement['actual_sha256'], 'size_bytes': measurement['actual_size_bytes'],
            'source_reported_schema': item['source_reported_schema'],
            'source_reported_num_rows': item.get('source_reported_num_rows'),
        })
    max_attempts = context['settings'].get('max_attempts', 3)
    expected = {
        'record_version': 1, 'kind': 'SILVER_BUILD', **asdict(spec),
        'bronze_run_id': context['bronze_run_id'], 'bronze_bucket': bucket,
        'airflow_dag_run_id': context['airflow_dag_run_id'],
        'plan_ref': frozen['plan_ref'], 'plan_sha256': plan_sha256,
        'report_ref': frozen['report_ref'], 'report_sha256': hashlib.sha256(report_raw).hexdigest(),
        'source_lock_ref': bronze.uri(source_lock_key), 'source_lock_sha256': source_lock_sha256,
        'file_checks_ref': bronze.uri(checks_key), 'file_checks_sha256': checks_sha256,
        'inputs': inputs, 'code': code, 'config': config, 'dependencies': dependencies,
        'spark_version': '4.1.1', 'spark_image': os.getenv('SPARK_IMAGE', 'rag-office-spark:4.1.1'),
        'max_build_attempts': max_attempts,
        'output_root': f"s3://{os.getenv('MINIO_SILVER_BUCKET', 'silver')}/builds/{spec.silver_build_id}/executions",
    }

    def new_request():
        execution_id = str(uuid4())
        return {**expected, 'execution_id': execution_id,
                'output_prefix': f"{expected['output_root']}/{execution_id}/"}

    key = context['request_root'] + '/silver/build-request.json'
    request = requests.get_or_create(key, new_request)
    if any(request.get(field) != value for field, value in expected.items()):
        raise ValueError('Code/config/input changed for a persisted build request; use a new DAG run')
    execution_id = str(UUID(request['execution_id']))
    if (execution_id != request['execution_id']
            or request.get('output_prefix') != f"{expected['output_root']}/{execution_id}/"):
        raise ValueError('Build request execution ID or output prefix is invalid')
    saved_raw = requests.store.read_bytes(key)
    if json.loads(saved_raw) != request:
        raise ValueError('Persisted build request changed while preparing the execution')

    decision = lookup_build(
        download_result=result, source_plan=source_plan, source_files=source_files,
        config=config, dependencies=dependencies, execution_id=execution_id,
        catalog=BuildCatalog(connect_catalog), read_bytes=lambda ref: read_uri(bronze, ref),
        airflow_dag_run_id=request['airflow_dag_run_id'], output_prefix=request['output_prefix'],
        max_attempts=max_attempts, verify_manifest=None,
    ) #Cập nhật thông tin vào postgres
    execution = decision['execution']
    if execution['status'] != 'RUNNING':
        raise InvalidTransition('Build execution has finished; preparation cannot restart it')
    return {
        'request_root': context['request_root'], 'bronze_run_id': context['bronze_run_id'],
        'airflow_dag_run_id': context['airflow_dag_run_id'],
        'silver_build_id': spec.silver_build_id, 'execution_id': execution_id,
        'build_request_ref': requests.store.uri(key),
        'build_request_sha256': hashlib.sha256(saved_raw).hexdigest(),
        'decision': decision['decision'], 'execution_status': execution['status'],
        'pipeline_status': 'BUILD_PREPARED',
    }


def prepare_profile_attempt(pointer: dict) -> dict:
    """Bind one profile attempt to an immutable request before Spark starts."""
    _, requests, context = context_for(pointer)
    build_raw = read_uri(requests.store, pointer['build_request_ref'])
    build = json.loads(build_raw)
    build_digest = hashlib.sha256(build_raw).hexdigest()
    
    execution_id = str(UUID(build['execution_id']))
    if execution_id != build['execution_id']:
        raise ValueError('Noncanonical build execution UUID')
    output_root = f"silver-profile/{build['silver_build_id']}/{execution_id}"
    catalog = StageAttemptCatalog(connect_catalog)
    attempt = catalog.get_or_start_attempt(
        execution_id, 'PROFILE', max_attempts=3, output_root=requests.store.uri(output_root),
    ) #Insert dữ liệu vào postgres
    attempt_id = str(attempt['stage_attempt_id'])
    prepared = {
        **pointer, 'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'],
        'profile_status': attempt['status'],
    }
    if attempt['status'] == 'SUCCEEDED':
        return {**prepared, 'profile_completion_ref': attempt['checkpoint_ref'],
                'profile_completion_sha256': attempt['checkpoint_sha256'],
                'pipeline_status': 'SOURCE_PROFILE_COMPLETE'}

    output_key = f'{output_root}/{attempt_id}'
    if attempt['output_prefix'] != requests.store.uri(output_key) + '/':
        raise ValueError('Profile attempt output does not match the request location')
    key = output_key + '/request.json'
    request_ref = requests.store.uri(key)
    if attempt['request_ref'] is not None and attempt['request_ref'] != request_ref:
        raise ValueError('Profile attempt is bound to a different request')
    expected = {
        'record_version': 2, 'stage': 'P2-01_SOURCE_PROFILE',
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'],
        'execution_id': execution_id, 'silver_build_id': build['silver_build_id'],
        'snapshot_id': build['snapshot_id'], 'input_fingerprint': build['input_fingerprint'],
        'bronze_run_id': build['bronze_run_id'], 'bronze_bucket': build['bronze_bucket'],
        'build_request_ref': pointer['build_request_ref'], 'build_request_sha256': build_digest,
        'inputs': build['inputs'], 'code': build['code'], 'config': build['config'],
        'dependencies': build['dependencies'], 'spark_version': build['spark_version'],
        'spark_image': build['spark_image'], 'output_key': output_key,
    }
    requests.get_or_create(key, lambda: expected)
    request, digest = load_request(requests.store, request_ref)
    if request != expected:
        raise ValueError('Persisted profile request differs from the selected build and attempt')
    catalog.record_request(attempt_id, request_ref=request_ref, request_sha256=digest)
    return {**prepared, 'profile_request_ref': request_ref, 'profile_request_sha256': digest,
            'spark_image': build['spark_image'], 'pipeline_status': 'PROFILE_REQUEST_READY'}


def catalog_decision(pointer: dict) -> dict:
    bronze, requests, context = context_for(pointer)
    frozen = requests.read(context['request_root'] + '/bronze-result.json')
    if frozen is None:
        raise ValueError('Verified Bronze result is missing')
    report_ref = frozen['report_ref']
    result = {**json.loads(read_uri(bronze, report_ref)), 'report_ref': report_ref}
    source_plan = json.loads(read_uri(bronze, frozen['plan_ref']))
    profile_paths = {'profile': 'silver/jobs/profile.py',
                     'report_io': 'silver/profile_report.py',
                     'entrypoint': 'orchestration/jobs/profile.py'}
    source_files = {name: str(ROOT / path) for name, path in profile_paths.items()}
    source_files.update(identity=str(ROOT / 'silver/identity.py'),
                        catalog=str(ROOT / 'silver/builds.py'),
                        lookup=str(ROOT / 'silver/lookup.py'),
                        orchestration=str(Path(__file__).resolve()))
    config = profile_settings()
    dependencies = {name: version(name) for name in ('rag-office', 'boto3', 'psycopg2-binary')}
    dependencies['pyspark'] = '4.1.1'
    profile_code = {name: {'path': path, 'sha256': hashlib.sha256((ROOT / path).read_bytes()).hexdigest()}
                    for name, path in profile_paths.items()}
    measured = {(f['config'], f['split'], f['source_path']): f for f in result['files']}
    inputs = {name: [] for name in config['key_columns']}
    bucket = source_plan['storage']['bucket']
    for item in source_plan['files']:
        measurement = measured[(item['config'], item['split'], item['source_path'])]
        inputs[item['config']].append({
            'ref': f"s3://{bucket}/{item['storage_path']}", 'config': item['config'],
            'split': item['split'], 'source_path': item['source_path'],
            'sha256': measurement['actual_sha256'], 'size_bytes': measurement['actual_size_bytes'],
            'source_reported_schema': item['source_reported_schema'],
            'source_reported_num_rows': item.get('source_reported_num_rows'),
        })
    spec = make_build_spec(download_result=result, source_plan=source_plan,
                           source_files=source_files, config=config, dependencies=dependencies)
    catalog = BuildCatalog(connect_catalog)
    max_attempts = context['settings'].get('max_attempts', 3)
    for attempt in range(1, max_attempts + 1):
        key = f"{context['request_root']}/silver/profile/attempt-{attempt:03d}.json"
        def new_request():
            execution_id = str(uuid4())
            return {
                'stage': 'P2-01_SOURCE_PROFILE', 'bronze_run_id': context['bronze_run_id'],
                'bronze_bucket': bucket, 'execution_id': execution_id,
                'snapshot_id': spec.snapshot_id, 'silver_build_id': spec.silver_build_id,
                'input_fingerprint': spec.input_fingerprint, 'plan_ref': frozen['plan_ref'],
                'report_ref': report_ref, 'config': config, 'dependencies': dependencies,
                'inputs': inputs, 'profile_code': profile_code, 'spark_version': '4.1.1',
                'output_key': f'silver-profile/{spec.silver_build_id}/{execution_id}',
                'spark_image': os.getenv('SPARK_IMAGE', 'rag-office-spark:4.1.1'),
            }
        request = requests.get_or_create(key, new_request)
        decision = lookup_build(
            download_result=result, source_plan=source_plan, source_files=source_files,
            config=config, dependencies=dependencies, execution_id=request['execution_id'],
            catalog=catalog, read_bytes=lambda ref: read_uri(bronze, ref),
            airflow_dag_run_id=context['airflow_dag_run_id'],
            output_prefix=f"s3://{os.getenv('MINIO_SILVER_BUCKET', 'silver')}/builds/{spec.silver_build_id}/attempts/{request['execution_id']}/",
            max_attempts=max_attempts,
            # No business manifest/verifier exists yet. Never claim safe reuse
            # by supplying a callback that unconditionally returns True.
            verify_manifest=None,
        )
        execution = decision['execution']
        if decision['decision'] == 'EXISTING' and execution['status'] == 'FAILED':
            continue
        summary = {
            **pointer, 'silver_build_id': spec.silver_build_id,
            'execution_id': request['execution_id'], 'decision': decision['decision'],
            'execution_status': execution['status'], 'request_ref': requests.store.uri(key),
            'pipeline_status': 'AWAITING_SOURCE_PROFILE', 'transform_launched': False,
            'profile_request_ref': requests.store.uri(key),
            'spark_image': request['spark_image'],
        }
        return summary
    raise RuntimeError('Silver attempt budget exhausted')


def finish_profile(pointer):
    """Accept reports only after the matching container has definitively exited."""
    import docker
    if not isinstance(pointer, dict) or 'execution_id' not in pointer:
        raise ValueError('No prepared profiling execution')
    client = docker.from_env() #tạo client để giao tiếp với docker
    try:
        container = client.containers.get(f"rag-silver-{pointer['execution_id']}")
        container.reload()
        expected_command = [
            '/opt/spark/jobs/profile.py', '--request-ref', pointer['profile_request_ref'],
            '--execution-id', pointer['execution_id'],
        ]
        config = container.attrs['Config']
        if (container.labels.get('rag-office.stage') != 'source-profile'
                or config.get('Cmd') != expected_command
                or config.get('Image') != pointer['spark_image']):
            raise RuntimeError('Container command/image does not match the profiling request')
        if container.status not in {'exited', 'dead'}:
            raise RuntimeError('Profiling job state is unknown or still active; no automatic failure/takeover')
        exit_code = container.attrs['State']['ExitCode']
    finally:
        client.close()
    _, requests, _ = context_for(pointer)
    request, digest = load_request(requests.store, pointer['profile_request_ref'])
    try:
        if exit_code != 0:
            raise ValueError('Profiling container failed')
    except Exception:
        # Container is confirmed stopped. Error evidence is stable on redelivery.
        error_key = request['output_key'] + '/gate-failure.json'
        artifact = publish(requests.store, error_key, {
            'execution_id': request['execution_id'], 'silver_build_id': request['silver_build_id'],
            'error_code': 'SOURCE_PROFILE_GATE_FAILED', 'request_sha256': digest,
        })
        BuildCatalog(connect_catalog).fail(request['execution_id'], error_code='SOURCE_PROFILE_GATE_FAILED',
                                           error_ref=artifact['ref'])
        raise RuntimeError('Source profile failed; inspect gate-failure.json and per-config reports') from None
    # This is only a stage completion; leave the Silver build RUNNING for P2-02+.
    return {**pointer, 'pipeline_status': 'SOURCE_PROFILE_COMPLETE', 'transform_launched': True}
