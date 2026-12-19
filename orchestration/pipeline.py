from dataclasses import asdict
from functools import partial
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
from silver.identity import canonical_bytes, make_build_spec, snapshot_id
from silver.lookup import lookup_build
from orchestration.requests import RequestStore
from orchestration.spark_adapter import (
    run_lineage_container, run_normalize_container, run_profile_container, run_reconcile_container,
    run_parse_container, run_relationships_container,
)
from silver import lineage_report, manifest, normalize_report, parse_report, reconcile_report, relationship_report
from silver.lineage import settings as lineage_settings
from silver.jobs.profile import settings as profile_settings
from silver.normalize import REQUEST_STAGE as NORMALIZE_REQUEST_STAGE, STAGE as NORMALIZE_STAGE
from silver.normalize import settings as normalize_settings
from silver.profile_errors import BLOCKING_CODES, classify_failure
from silver.profile_report import (
    load_completion, load_container_result, load_request, publish, publish_completion,
)
from silver.stage_attempts import StageAttemptCatalog

ROOT = Path(os.getenv('RAG_APP_ROOT', Path(__file__).resolve().parents[1]))
MAX_PROFILE_ATTEMPTS = 3
MAX_LINEAGE_ATTEMPTS = 3
MAX_NORMALIZE_ATTEMPTS = 3
MAX_RECONCILE_ATTEMPTS = 3
MAX_RELATIONSHIP_ATTEMPTS = 3
MAX_PARSE_ATTEMPTS = 3


class ProfileRetryRequired(RuntimeError):
    """A confirmed temporary failure needs another Airflow task invocation."""


class ProfileExecutionFailed(RuntimeError):
    """The build execution has a confirmed terminal profile failure."""


class LineageRetryRequired(RuntimeError):
    """A confirmed temporary lineage failure permits another stage attempt."""


class LineageExecutionFailed(RuntimeError):
    """A confirmed terminal lineage failure ends this build execution."""


class NormalizeExecutionFailed(RuntimeError):
    """A confirmed terminal normalization failure ends this build execution."""


class ReconcileExecutionFailed(RuntimeError):
    """A confirmed terminal reconciliation failure ends this build execution."""


class RelationshipExecutionFailed(RuntimeError):
    """A confirmed terminal relationship failure ends this build execution."""


class ParseExecutionFailed(RuntimeError):
    """A confirmed terminal parser failure ends this execution."""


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
    numeric = {'max_attempts', 'max_concurrent_files', 'max_attempts_per_file'}
    allowed = numeric | {'bronze_run_id', 'parse_mode', 'sample_id'}
    parse_report.validate_mode(conf)
    if set(conf) - allowed:
        raise ValueError('Unsupported DAG configuration fields')
    for key in numeric:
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
    Stage attempts are allocated independently by the source_profile task.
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
        'profile_errors': 'silver/profile_errors.py',
        'report_io': 'silver/profile_report.py',
        'entrypoint': 'orchestration/jobs/source_profile.py',
        'lineage': 'silver/lineage.py',
        'lineage_job': 'silver/jobs/lineage.py',
        'lineage_io': 'silver/lineage_report.py',
        'lineage_entrypoint': 'orchestration/jobs/source_lineage.py',
        'normalize': 'silver/normalize.py',
        'normalize_job': 'silver/jobs/normalize_metadata.py',
        'normalize_io': 'silver/normalize_report.py',
        'normalize_entrypoint': 'orchestration/jobs/normalize_metadata.py',
        **reconcile_report.CODE_PATHS,
        **relationship_report.CODE_PATHS,
        'spark_adapter': 'orchestration/spark_adapter.py',
        'spark_defaults': 'orchestration/spark/spark-defaults.conf',
        'identity': 'silver/identity.py',
        'catalog': 'silver/builds.py',
        'stage_catalog': 'silver/stage_attempts.py',
        'lookup': 'silver/lookup.py',
        'manifest': 'silver/manifest.py',
        'orchestration': 'orchestration/pipeline.py',
    }
    parse_enabled = 'parse_mode' in context['settings']
    if parse_enabled:
        code_paths.update(parse_report.CODE_PATHS)
    source_files = {name: ROOT / path for name, path in code_paths.items()}
    code = {name: {'path': code_paths[name], 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
            for name, path in source_files.items()}
    config = {**profile_settings(), 'lineage': lineage_settings(), 'normalize_metadata': normalize_settings(),
              'reconcile_documents': reconcile_report.settings(),
              'resolve_relationships': relationship_report.settings()}
    dependencies = {name: version(name) for name in ('rag-office', 'boto3', 'psycopg2-binary')}
    dependencies['pyspark'] = '4.1.1'
    if parse_enabled:
        config['parse_documents'] = parse_report.settings(
            context['settings'], snapshot_id(source_plan), source_plan['repo_id'],
        )
        dependencies['lxml'] = '6.2.1'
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
        'silver_bucket': os.getenv('MINIO_SILVER_BUCKET', 'silver'),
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

    silver = Storage(requests.store.client, bucket=request['silver_bucket'])
    decision = lookup_build(
        download_result=result, source_plan=source_plan, source_files=source_files,
        config=config, dependencies=dependencies, execution_id=execution_id,
        catalog=BuildCatalog(connect_catalog), read_bytes=lambda ref: read_uri(bronze, ref),
        airflow_dag_run_id=request['airflow_dag_run_id'], output_prefix=request['output_prefix'],
        max_attempts=max_attempts, verify_manifest=partial(manifest.verify_manifest, silver),
    ) #Cập nhật thông tin vào postgres
    execution = decision['execution']
    prepared = {
        'request_root': context['request_root'], 'bronze_run_id': context['bronze_run_id'],
        'airflow_dag_run_id': context['airflow_dag_run_id'],
        'silver_build_id': spec.silver_build_id, 'execution_id': execution_id,
        'build_request_ref': requests.store.uri(key),
        'build_request_sha256': hashlib.sha256(saved_raw).hexdigest(),
        'decision': decision['decision'], 'execution_status': execution['status'],
        'pipeline_status': 'BUILD_PREPARED',
    }
    # A lost response can yield EXISTING for either a reused or a completed run.
    if execution['status'] in ('REUSED', 'SUCCEEDED'):
        return _published_pointer(prepared, execution)
    if execution['status'] != 'RUNNING':
        raise InvalidTransition('Build execution has finished; preparation cannot restart it')
    return prepared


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
        execution_id, 'PROFILE', max_attempts=MAX_PROFILE_ATTEMPTS,
        output_root=requests.store.uri(output_root),
    ) #Insert dữ liệu vào postgres
    attempt_id = str(attempt['stage_attempt_id'])
    prepared = {
        **pointer, 'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'],
        'profile_status': attempt['status'],
    }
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
    if attempt['status'] != 'SUCCEEDED':
        requests.get_or_create(key, lambda: expected)
    request, digest = load_request(requests.store, request_ref)
    if request != expected:
        raise ValueError('Persisted profile request differs from the selected build and attempt')
    ready = {**prepared, 'profile_request_ref': request_ref, 'profile_request_sha256': digest,
             'spark_image': build['spark_image']}
    if attempt['status'] == 'SUCCEEDED':
        if attempt['request_ref'] != request_ref or attempt['request_sha256'] != digest:
            raise ValueError('Completed profile request differs from the catalog')
        load_completion(requests.store, ready, attempt['checkpoint_ref'], attempt['checkpoint_sha256'])
        return {**ready, 'profile_completion_ref': attempt['checkpoint_ref'],
                'profile_completion_sha256': attempt['checkpoint_sha256'],
                'pipeline_status': 'SOURCE_PROFILE_COMPLETE'}
    catalog.record_request(attempt_id, request_ref=request_ref, request_sha256=digest)
    return {**ready, 'pipeline_status': 'PROFILE_REQUEST_READY'}


def record_profile_success(pointer: dict, outcome: dict) -> dict:
    """Publish the checkpoint before recording stage success; redelivery is safe."""
    _, requests, _ = context_for(pointer)
    artifact = publish_completion(requests.store, pointer, outcome)
    StageAttemptCatalog(connect_catalog).mark_succeeded(
        pointer['stage_attempt_id'], checkpoint_ref=artifact['ref'],
        checkpoint_sha256=artifact['sha256'],
    )
    # Completing PROFILE leaves the build execution RUNNING for later stages.
    return {**pointer, 'profile_status': 'SUCCEEDED',
            'profile_completion_ref': artifact['ref'], 'profile_completion_sha256': artifact['sha256'],
            'pipeline_status': 'SOURCE_PROFILE_COMPLETE'}


def record_profile_failure(pointer: dict, outcome: dict) -> dict:
    _, requests, _ = context_for(pointer)
    store = requests.store
    request, digest, identity, saved, outcome_raw = load_container_result(store, pointer, outcome)
    root = request['output_key']
    if saved['container_state'] == 'exited' and saved['exit_code'] == 0:
        raise ValueError('A successful container cannot be recorded as failed')

    failure_key = root + '/failure.json'
    failure_raw = store.read_optional(failure_key)
    failure = None
    error_code = 'SOURCE_PROFILE_UNKNOWN_ERROR'
    if failure_raw is not None:
        failure = json.loads(failure_raw)
        if (not isinstance(failure, dict) or failure.get('stage') != 'SOURCE_PROFILE'
                or failure.get('status') != 'FAILED'
                or any(failure.get(key) != identity[key] for key in
                       ('silver_build_id', 'execution_id', 'stage_attempt_id', 'request_sha256'))
                or not isinstance(failure.get('error_code'), str) or not failure['error_code'].strip()):
            raise ValueError('Job failure does not match the profile attempt')
        error_code = failure['error_code']
        # A known data blocker takes precedence over a claimed temporary error.
        blockers = failure.get('blocking_errors', [])
        if not isinstance(blockers, list) or any(not isinstance(item, dict) for item in blockers):
            raise ValueError('Invalid profile blocking errors')
        if blockers:
            error_code = next((item['code'] for item in blockers
                               if item.get('code') in BLOCKING_CODES), 'SOURCE_PROFILE_UNKNOWN_ERROR')
    classification = classify_failure(error_code)
    artifact = publish(store, root + '/attempt-failure.json', {
        **identity, 'container_id': saved['container_id'],
        'container_state': saved['container_state'], 'exit_code': saved['exit_code'],
        'container_result_ref': store.uri(root + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(outcome_raw).hexdigest(),
        'job_failure_ref': store.uri(failure_key) if failure is not None else None,
        'job_failure_sha256': hashlib.sha256(failure_raw).hexdigest() if failure_raw is not None else None,
        'job_failure': failure, **classification,
    })
    StageAttemptCatalog(connect_catalog).mark_failed(
        request['stage_attempt_id'], error_code=classification['error_code'],
        error_ref=artifact['ref'], retryable=classification['retryable'],
    )
    return {**pointer, 'profile_status': 'FAILED', 'profile_error_ref': artifact['ref'],
            **classification, 'pipeline_status': 'SOURCE_PROFILE_FAILED'}


#Đánh dấu exec và build là failed
def _fail_profile_execution(attempt: dict) -> None:
    """Finish only confirmed non-retryable failures or exhausted stage attempts."""
    if (attempt['status'] != 'FAILED'
            or (attempt['retryable'] and attempt['attempt_no'] < MAX_PROFILE_ATTEMPTS)):
        raise InvalidTransition('Profile failure does not terminate the execution')
    error_code = ('SOURCE_PROFILE_ATTEMPT_BUDGET_EXHAUSTED' if attempt['retryable']
                  else attempt['error_code'])
    # fail() accepts redelivery of the exact same error code/ref after a lost
    # commit reply. Do not catch transport errors and claim the update succeeded.
    BuildCatalog(connect_catalog).fail(
        str(attempt['execution_id']), error_code=error_code, error_ref=attempt['error_ref'],
    )
    raise ProfileExecutionFailed(f"{error_code}; inspect {attempt['error_ref']}")


def run_source_profile(pointer: dict, environment: dict[str, str]) -> dict:
    """Handle one profile attempt per task invocation, recovering existing work."""
    _, requests, _ = context_for(pointer)
    store = requests.store
    build_raw = read_uri(store, pointer['build_request_ref'])
    build = json.loads(build_raw)
    if (hashlib.sha256(build_raw).hexdigest() != pointer['build_request_sha256']
            or any(build[field] != pointer[field] for field in ('silver_build_id', 'execution_id'))):
        raise ValueError('Build request differs from the prepared execution')
    catalog = StageAttemptCatalog(connect_catalog)
    previous = catalog.get_latest_attempt(pointer['execution_id'], 'PROFILE')
    if previous is not None:
        expected_prefix = store.uri(
            f"silver-profile/{build['silver_build_id']}/{build['execution_id']}/{previous['stage_attempt_id']}"
        ) + '/'
        if previous['output_prefix'] != expected_prefix:
            raise ValueError('Profile attempt belongs to a different output location')
        if (previous['status'] == 'FAILED'
                and (not previous['retryable'] or previous['attempt_no'] >= MAX_PROFILE_ATTEMPTS)):
            # This also runs when the previous invocation committed build failure
            # but Airflow did not receive the reply. No new attempt is allocated.
            _fail_profile_execution(previous)

    prepared = prepare_profile_attempt(pointer)
    if prepared['profile_status'] == 'SUCCEEDED':
        return prepared
    outcome = run_profile_container(prepared, store, environment)
    if outcome['container_state'] == 'exited' and outcome['exit_code'] == 0:
        return record_profile_success(prepared, outcome)

    failure = record_profile_failure(prepared, outcome)
    if not failure['retryable'] or failure['attempt_no'] >= MAX_PROFILE_ATTEMPTS:
        _fail_profile_execution({
            'status': 'FAILED', 'execution_id': failure['execution_id'],
            'attempt_no': failure['attempt_no'], 'retryable': failure['retryable'],
            'error_code': failure['error_code'], 'error_ref': failure['profile_error_ref'],
        })
    # Airflow retries only this task. The next invocation allocates a new UUID
    # because the catalog now contains a confirmed FAILED, retryable attempt.
    raise ProfileRetryRequired(
        f"Profile attempt {failure['attempt_no']}/{MAX_PROFILE_ATTEMPTS} failed: "
        f"{failure['error_code']}; inspect {failure['profile_error_ref']}"
    )


def _lineage_build(store: Storage, pointer: dict) -> dict:
    raw = read_uri(store, pointer['build_request_ref'])
    build = json.loads(raw)
    if (hashlib.sha256(raw).hexdigest() != pointer['build_request_sha256']
            or any(build[key] != pointer[key] for key in ('silver_build_id', 'execution_id'))):
        raise ValueError('Silver build request differs from the prepared execution')
    return build


def prepare_lineage_attempt(pointer: dict) -> dict:
    """Bind a LINEAGE slot only after the exact PROFILE checkpoint is accepted."""
    _, requests, _ = context_for(pointer)
    store = requests.store
    build = _lineage_build(store, pointer)
    catalog = StageAttemptCatalog(connect_catalog)
    profile = catalog.get_latest_attempt(build['execution_id'], 'PROFILE')
    profile_id = pointer['stage_attempt_id']
    if (profile is None or profile['status'] != 'SUCCEEDED'
            or str(profile['stage_attempt_id']) != profile_id
            or profile['checkpoint_ref'] != pointer['profile_completion_ref']
            or profile['checkpoint_sha256'] != pointer['profile_completion_sha256']
            or profile['request_ref'] != pointer['profile_request_ref']
            or profile['request_sha256'] != pointer['profile_request_sha256']):
        raise ValueError('No matching completed PROFILE attempt for lineage')
    gate = {
        **build, 'config': build['config']['lineage'],
        'build_request_ref': pointer['build_request_ref'],
        'build_request_sha256': pointer['build_request_sha256'], 'profile_stage_attempt_id': profile_id,
        **{key: pointer[key] for key in ('profile_request_ref', 'profile_request_sha256',
                                       'profile_completion_ref', 'profile_completion_sha256')},
    }
    lineage_report.verify_profile_gate(store, gate)
    root = f"silver-lineage/{build['silver_build_id']}/{build['execution_id']}"
    attempt = catalog.get_or_start_attempt(build['execution_id'], 'LINEAGE',
                                           max_attempts=MAX_LINEAGE_ATTEMPTS, output_root=store.uri(root))
    attempt_id = str(attempt['stage_attempt_id'])
    output_key = root + '/' + attempt_id
    ref = store.uri(output_key + '/request.json')
    if (attempt['output_prefix'] != store.uri(output_key) + '/'
            or (attempt['request_ref'] is not None and attempt['request_ref'] != ref)):
        raise ValueError('Lineage catalog attempt belongs to a different output/request')
    expected = {
        'record_version': 1, 'stage': 'P2-02_SOURCE_LINEAGE',
        **{key: build[key] for key in ('silver_build_id', 'execution_id', 'snapshot_id', 'input_fingerprint',
                                      'bronze_run_id', 'bronze_bucket', 'silver_bucket', 'inputs', 'code',
                                      'dependencies', 'spark_version', 'spark_image')},
        **{key: gate[key] for key in ('build_request_ref', 'build_request_sha256', 'profile_stage_attempt_id',
                                     'profile_request_ref', 'profile_request_sha256',
                                     'profile_completion_ref', 'profile_completion_sha256')},
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'],
        'config': build['config']['lineage'], 'output_key': output_key,
        'data_output_prefix': build['output_prefix'] + f'lineage/{attempt_id}/',
    }
    if attempt['status'] != 'SUCCEEDED':
        requests.get_or_create(output_key + '/request.json', lambda: expected)
    request, digest = lineage_report.load_request(store, ref)
    if request != expected:
        raise ValueError('Persisted lineage request differs from its build/profile/attempt')
    prepared = {
        **pointer, 'profile_stage_attempt_id': profile_id, 'profile_attempt_no': profile['attempt_no'],
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'lineage_status': attempt['status'],
        'lineage_request_ref': ref, 'lineage_request_sha256': digest, 'spark_image': build['spark_image'],
    }
    if attempt['status'] == 'SUCCEEDED':
        if attempt['request_sha256'] != digest or attempt['request_ref'] != ref:
            raise ValueError('Completed lineage request differs from the catalog')
        lineage_report.load_completion(store, prepared, attempt['checkpoint_ref'], attempt['checkpoint_sha256'])
        return {**prepared, 'lineage_completion_ref': attempt['checkpoint_ref'],
                'lineage_completion_sha256': attempt['checkpoint_sha256'],
                'pipeline_status': 'SOURCE_LINEAGE_COMPLETE'}
    catalog.record_request(attempt_id, request_ref=ref, request_sha256=digest)
    return {**prepared, 'pipeline_status': 'LINEAGE_REQUEST_READY'} 


def record_lineage_success(pointer: dict, outcome: dict) -> dict:
    _, requests, _ = context_for(pointer)
    artifact = lineage_report.publish_completion(requests.store, pointer, outcome)
    StageAttemptCatalog(connect_catalog).mark_succeeded(
        pointer['stage_attempt_id'], checkpoint_ref=artifact['ref'], checkpoint_sha256=artifact['sha256'],
    )
    return {**pointer, 'lineage_status': 'SUCCEEDED', 'lineage_completion_ref': artifact['ref'],
            'lineage_completion_sha256': artifact['sha256'], 'pipeline_status': 'SOURCE_LINEAGE_COMPLETE'}


def record_lineage_failure(pointer: dict, outcome: dict) -> dict:
    _, requests, _ = context_for(pointer)
    store = requests.store
    request, digest, identity, result, raw = lineage_report.load_container_result(store, pointer, outcome)
    if result['container_state'] == 'exited' and result['exit_code'] == 0:
        raise ValueError('A successful lineage container cannot be marked failed')
    key = request['output_key'] + '/failure.json'
    failure_raw = store.read_optional(key)
    failure = json.loads(failure_raw) if failure_raw is not None else None
    code = 'SOURCE_LINEAGE_UNKNOWN_ERROR'
    if failure is not None:
        if (not isinstance(failure, dict) or failure.get('stage') != 'SOURCE_LINEAGE'
                or failure.get('status') != 'FAILED' or not isinstance(failure.get('error_code'), str)
                or not failure['error_code'].strip()
                or any(failure.get(k) != v for k, v in {
                    'silver_build_id': request['silver_build_id'], 'execution_id': request['execution_id'],
                    'stage_attempt_id': request['stage_attempt_id'], 'request_sha256': digest,
                }.items())):
            raise ValueError('Lineage failure does not match its attempt')
        code = failure['error_code']
    classification = lineage_report.classify_failure(code)
    artifact = publish(store, request['output_key'] + '/attempt-failure.json', {
        **identity, 'container_id': result['container_id'], 'container_state': result['container_state'],
        'exit_code': result['exit_code'], 'container_result_ref': store.uri(request['output_key'] + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(raw).hexdigest(),
        'job_failure_ref': store.uri(key) if failure is not None else None,
        'job_failure_sha256': hashlib.sha256(failure_raw).hexdigest() if failure_raw is not None else None,
        'job_failure': failure, **classification,
    })
    StageAttemptCatalog(connect_catalog).mark_failed(pointer['stage_attempt_id'], error_code=code,
                                                    error_ref=artifact['ref'], retryable=classification['retryable'])
    return {**pointer, 'lineage_status': 'FAILED', 'lineage_error_ref': artifact['ref'], **classification,
            'pipeline_status': 'SOURCE_LINEAGE_FAILED'}


def _fail_lineage_execution(attempt: dict) -> None:
    if (attempt['status'] != 'FAILED'
            or (attempt['retryable'] and attempt['attempt_no'] < MAX_LINEAGE_ATTEMPTS)):
        raise InvalidTransition('Lineage failure does not terminate the execution')
    code = 'SOURCE_LINEAGE_ATTEMPT_BUDGET_EXHAUSTED' if attempt['retryable'] else attempt['error_code']
    BuildCatalog(connect_catalog).fail(str(attempt['execution_id']), error_code=code, error_ref=attempt['error_ref'])
    raise LineageExecutionFailed(f"{code}; inspect {attempt['error_ref']}")


def run_source_lineage(pointer: dict, environment: dict[str, str]) -> dict:
    """Retry only LINEAGE; never allocate a new PROFILE or build execution."""
    _, requests, _ = context_for(pointer)
    build = _lineage_build(requests.store, pointer)
    previous = StageAttemptCatalog(connect_catalog).get_latest_attempt(build['execution_id'], 'LINEAGE')
    if previous is not None:
        prefix = requests.store.uri(f"silver-lineage/{build['silver_build_id']}/{build['execution_id']}/"
                                    f"{previous['stage_attempt_id']}") + '/'
        if previous['output_prefix'] != prefix:
            raise ValueError('Lineage attempt belongs to another output prefix')
        if previous['status'] == 'FAILED' and (not previous['retryable'] or previous['attempt_no'] >= MAX_LINEAGE_ATTEMPTS):
            _fail_lineage_execution(previous)
    prepared = prepare_lineage_attempt(pointer)
    if prepared['lineage_status'] == 'SUCCEEDED':
        return prepared
    outcome = run_lineage_container(prepared, requests.store, environment)
    if outcome['container_state'] == 'exited' and outcome['exit_code'] == 0:
        return record_lineage_success(prepared, outcome)
    failure = record_lineage_failure(prepared, outcome)
    if not failure['retryable'] or failure['attempt_no'] >= MAX_LINEAGE_ATTEMPTS:
        _fail_lineage_execution({'status': 'FAILED', 'execution_id': failure['execution_id'],
                                'attempt_no': failure['attempt_no'], 'retryable': failure['retryable'],
                                'error_code': failure['error_code'], 'error_ref': failure['lineage_error_ref']})
    raise LineageRetryRequired(f"Lineage attempt {failure['attempt_no']}/{MAX_LINEAGE_ATTEMPTS} failed: "
                               f"{failure['error_code']}; inspect {failure['lineage_error_ref']}")


def _normalize_input(store: Storage, catalog: StageAttemptCatalog, pointer: dict, build: dict) -> dict:
    lineage = catalog.get_latest_attempt(build['execution_id'], 'LINEAGE')
    lineage_id = pointer['stage_attempt_id']
    if (lineage is None or lineage['status'] != 'SUCCEEDED'
            or str(lineage['stage_attempt_id']) != lineage_id
            or lineage['request_ref'] != pointer['lineage_request_ref']
            or lineage['request_sha256'] != pointer['lineage_request_sha256']
            or lineage['checkpoint_ref'] != pointer['lineage_completion_ref']
            or lineage['checkpoint_sha256'] != pointer['lineage_completion_sha256']):
        raise ValueError('No matching completed LINEAGE attempt for metadata normalization')
    frozen = {
        **{key: build[key] for key in (*normalize_report.BUILD_FIELDS, 'silver_bucket', 'code')},
        'lineage_stage_attempt_id': lineage_id,
        **{key: pointer[key] for key in ('lineage_request_ref', 'lineage_request_sha256',
                                       'lineage_completion_ref', 'lineage_completion_sha256',
                                       'build_request_ref', 'build_request_sha256')},
    }
    return {**frozen, 'metadata_input': normalize_report.load_metadata_input(store, frozen),
            'config': build['config']['normalize_metadata']}


def _record_spark_failure(store: Storage, catalog: StageAttemptCatalog, pointer: dict, outcome: dict, report_io) -> dict:
    request, digest, identity, result, raw = report_io.load_container_result(store, pointer, outcome)
    if result['container_state'] == 'exited' and result['exit_code'] == 0:
        raise ValueError('A successful Spark container cannot be marked failed')
    root = request['output_key']
    failure_raw = store.read_optional(root + '/failure.json')
    failure = None
    code = report_io.UNKNOWN_ERROR
    if result['container_state'] == 'exited' and result['exit_code'] == report_io.TEMPORARY_IO_EXIT:
        code = report_io.TEMPORARY_IO_ERROR
    if failure_raw is not None:
        failure = json.loads(failure_raw)
        if (not normalize_report.matching(failure, {
            **report_io.report_identity(request, digest), 'status': 'FAILED',
        }) or not isinstance(failure.get('error_code'), str) or not failure['error_code'].strip()):
            raise ValueError('Spark failure does not match its attempt')
        code = failure['error_code']
    classification = report_io.classify_failure(code)
    artifact = publish(store, root + '/attempt-failure.json', {
        **identity, 'container_id': result['container_id'], 'container_state': result['container_state'],
        'exit_code': result['exit_code'], 'container_result_ref': store.uri(root + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(raw).hexdigest(),
        'job_failure_ref': store.uri(root + '/failure.json') if failure is not None else None,
        'job_failure_sha256': hashlib.sha256(failure_raw).hexdigest() if failure_raw is not None else None,
        **classification,
    })
    return catalog.mark_failed(pointer['stage_attempt_id'], error_ref=artifact['ref'], **classification)


def _fail_normalize_execution(attempt: dict) -> None:
    code = 'NORMALIZE_METADATA_ATTEMPT_BUDGET_EXHAUSTED' if attempt['retryable'] else attempt['error_code']
    BuildCatalog(connect_catalog).fail(str(attempt['execution_id']), error_code=code, error_ref=attempt['error_ref'])
    raise NormalizeExecutionFailed(f"{code}; inspect {attempt['error_ref']}")


def _normalize_is_terminal(attempt: dict) -> bool:
    return (attempt['status'] == 'FAILED'
            and (not attempt['retryable'] or attempt['attempt_no'] >= MAX_NORMALIZE_ATTEMPTS))


def run_normalize_metadata(pointer: dict, environment: dict[str, str]) -> dict:
    """Recover or run one metadata normalization attempt for the completed lineage."""
    _, requests, _ = context_for(pointer)
    store = requests.store
    build = _lineage_build(store, pointer)
    catalog = StageAttemptCatalog(connect_catalog)
    root = f"silver-normalize-metadata/{build['silver_build_id']}/{build['execution_id']}"
    previous = catalog.get_latest_attempt(build['execution_id'], NORMALIZE_STAGE)
    if previous is not None and _normalize_is_terminal(previous):
        if previous['output_prefix'] != store.uri(f"{root}/{previous['stage_attempt_id']}/"):
            raise ValueError('Terminal normalize attempt belongs to a different output location')
        _fail_normalize_execution(previous)

    frozen = _normalize_input(store, catalog, pointer, build)
    attempt = catalog.get_or_start_attempt(build['execution_id'], NORMALIZE_STAGE,
                                           max_attempts=MAX_NORMALIZE_ATTEMPTS, output_root=store.uri(root))
    attempt_id = str(attempt['stage_attempt_id'])
    key = f'{root}/{attempt_id}'
    ref = store.uri(key + '/request.json')
    if attempt['output_prefix'] != store.uri(key + '/') or attempt['request_ref'] not in (None, ref):
        raise ValueError('Normalize attempt belongs to a different output or request location')
    expected = {
        **frozen, 'record_version': 1, 'stage': NORMALIZE_REQUEST_STAGE,
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'output_key': key,
        'data_output_prefix': build['output_prefix'] + f'normalize-metadata/{attempt_id}/',
    }
    if attempt['status'] != 'SUCCEEDED':
        requests.get_or_create(key + '/request.json', lambda: expected)
    request, digest = normalize_report.load_request(store, ref)
    if request != expected or attempt['request_sha256'] not in (None, digest):
        raise ValueError('Persisted normalize request differs from the lineage/build/attempt')
    prepared = {
        **pointer, 'lineage_stage_attempt_id': frozen['lineage_stage_attempt_id'],
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'spark_image': build['spark_image'],
        'normalize_request_ref': ref, 'normalize_request_sha256': digest,
    }
    if attempt['status'] == 'SUCCEEDED':
        normalize_report.load_completion(store, request, digest, attempt['checkpoint_ref'], attempt['checkpoint_sha256'])
    else:
        catalog.record_request(attempt_id, request_ref=ref, request_sha256=digest)
        outcome = run_normalize_container(prepared, store, environment)
        if outcome['container_state'] != 'exited' or outcome['exit_code'] != 0:
            failure = _record_spark_failure(store, catalog, prepared, outcome, normalize_report)
            if _normalize_is_terminal(failure):
                _fail_normalize_execution(failure)
            raise RuntimeError(f"Normalization attempt {failure['attempt_no']}/{MAX_NORMALIZE_ATTEMPTS} failed: "
                               f"{failure['error_code']}; inspect {failure['error_ref']}")
        artifact = normalize_report.publish_completion(store, prepared, outcome)
        attempt = catalog.mark_succeeded(attempt_id, checkpoint_ref=artifact['ref'], checkpoint_sha256=artifact['sha256'])
    return {
        **prepared, 'normalize_status': 'SUCCEEDED', 'normalize_completion_ref': attempt['checkpoint_ref'],
        'normalize_completion_sha256': attempt['checkpoint_sha256'], 'pipeline_status': 'NORMALIZE_METADATA_COMPLETE',
    }


def _completed_upstream(catalog: StageAttemptCatalog, pointer: dict,
                        stages: tuple[tuple[str, str, str], ...], task_name: str) -> dict:
    upstream = {}
    for name, stage, attempt_id in stages:
        expected = {
            'request_ref': pointer[f'{name}_request_ref'],
            'request_sha256': pointer[f'{name}_request_sha256'],
            'checkpoint_ref': pointer[f'{name}_completion_ref'],
            'checkpoint_sha256': pointer[f'{name}_completion_sha256'],
        }
        attempt = catalog.get_latest_attempt(pointer['execution_id'], stage)
        if (attempt is None or attempt['status'] != 'SUCCEEDED' or str(attempt['stage_attempt_id']) != attempt_id
                or any(attempt[key] != value for key, value in expected.items())):
            raise ValueError(f'No matching completed {stage} attempt for {task_name}')
        upstream[name] = {**expected, 'stage_attempt_id': attempt_id}
    return upstream 


def _reconcile_is_terminal(attempt: dict) -> bool:
    return (attempt['status'] == 'FAILED'
            and (not attempt['retryable'] or attempt['attempt_no'] >= MAX_RECONCILE_ATTEMPTS))


def _fail_reconcile_execution(attempt: dict) -> None:
    code = 'RECONCILE_DOCUMENTS_ATTEMPT_BUDGET_EXHAUSTED' if attempt['retryable'] else attempt['error_code']
    BuildCatalog(connect_catalog).fail(str(attempt['execution_id']), error_code=code, error_ref=attempt['error_ref'])
    raise ReconcileExecutionFailed(f"{code} | inspect {attempt['error_ref']}")


def run_reconcile_documents(pointer: dict, environment: dict[str, str]) -> dict:
    """Reconcile one execution using committed metadata and lineage inputs."""
    _, requests, _ = context_for(pointer)
    store = requests.store
    build = _lineage_build(store, pointer)
    catalog = StageAttemptCatalog(connect_catalog)
    root = reconcile_report.output_root(build['silver_build_id'], build['execution_id'])
    previous = catalog.get_latest_attempt(build['execution_id'], reconcile_report.STAGE)
    if previous is not None and _reconcile_is_terminal(previous):
        if previous['output_prefix'] != store.uri(f"{root}/{previous['stage_attempt_id']}/"):
            raise ValueError('Terminal reconcile attempt belongs to a different output location')
        _fail_reconcile_execution(previous)

    frozen = {
        **{key: build[key] for key in (*normalize_report.BUILD_FIELDS, 'silver_bucket', 'code')},
        **{key: pointer[key] for key in ('build_request_ref', 'build_request_sha256')},
        'upstream': _completed_upstream(catalog, pointer, (
            ('normalize', NORMALIZE_STAGE, pointer['stage_attempt_id']),
            ('lineage', 'LINEAGE', pointer['lineage_stage_attempt_id']),
        ), 'reconciliation'),
        'config': build['config']['reconcile_documents'],
    }
    inputs = reconcile_report.load_inputs(store, frozen)
    attempt = catalog.get_or_start_attempt(build['execution_id'], reconcile_report.STAGE,
                                           max_attempts=MAX_RECONCILE_ATTEMPTS, output_root=store.uri(root))
    attempt_id = str(attempt['stage_attempt_id'])
    key = f'{root}/{attempt_id}'
    ref = store.uri(key + '/request.json')
    if attempt['output_prefix'] != store.uri(key + '/') or attempt['request_ref'] not in (None, ref):
        raise ValueError('Reconcile attempt belongs to a different output or request location')
    expected = {
        **frozen, 'inputs': inputs, 'record_version': 1, 'stage': reconcile_report.REQUEST_STAGE,
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'output_key': key,
        'data_output_prefix': build['output_prefix'] + f'{reconcile_report.STAGE_LABEL}/{attempt_id}/',
    }
    if attempt['status'] != 'SUCCEEDED':
        requests.get_or_create(key + '/request.json', lambda: expected)
    request, digest = reconcile_report.load_request(store, ref)
    if request != expected or attempt['request_sha256'] not in (None, digest):
        raise ValueError('Persisted reconcile request differs from its inputs or attempt')
    prepared = {
        **pointer, 'normalize_stage_attempt_id': frozen['upstream']['normalize']['stage_attempt_id'],
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'spark_image': build['spark_image'],
        'reconcile_request_ref': ref, 'reconcile_request_sha256': digest,
    }
    if attempt['status'] == 'SUCCEEDED':
        reconcile_report.load_completion(store, request, digest, attempt['checkpoint_ref'], attempt['checkpoint_sha256'])
    else:
        catalog.record_request(attempt_id, request_ref=ref, request_sha256=digest)
        outcome = run_reconcile_container(prepared, store, environment)
        if outcome['container_state'] != 'exited' or outcome['exit_code'] != 0:
            failure = _record_spark_failure(store, catalog, prepared, outcome, reconcile_report)
            if _reconcile_is_terminal(failure):
                _fail_reconcile_execution(failure)
            raise RuntimeError(f"Reconcile attempt {failure['attempt_no']}/{MAX_RECONCILE_ATTEMPTS} failed | "
                               f"{failure['error_code']} | inspect {failure['error_ref']}")
        artifact = reconcile_report.publish_completion(store, prepared, outcome)
        attempt = catalog.mark_succeeded(attempt_id, checkpoint_ref=artifact['ref'], checkpoint_sha256=artifact['sha256'])
    return {**prepared, 'reconcile_status': 'SUCCEEDED', 'reconcile_completion_ref': attempt['checkpoint_ref'],
            'reconcile_completion_sha256': attempt['checkpoint_sha256'], 'pipeline_status': 'RECONCILE_DOCUMENTS_COMPLETE'}


def _relationship_failure_is_terminal(attempt: dict) -> bool:
    return (attempt['status'] == 'FAILED'
            and (not attempt['retryable'] or attempt['attempt_no'] >= MAX_RELATIONSHIP_ATTEMPTS))


def _fail_relationship_execution(attempt: dict) -> None:
    code = ('RESOLVE_RELATIONSHIPS_ATTEMPT_BUDGET_EXHAUSTED' if attempt['retryable'] else attempt['error_code'])
    BuildCatalog(connect_catalog).fail(str(attempt['execution_id']), error_code=code, error_ref=attempt['error_ref'])
    raise RelationshipExecutionFailed(f"{code} | inspect {attempt['error_ref']}")


def run_resolve_relationships(pointer: dict, environment: dict[str, str]) -> dict:
    """Resolve relationships for one execution using committed lineages and catalog."""
    _, requests, _ = context_for(pointer)
    store = requests.store
    build = _lineage_build(store, pointer)
    catalog = StageAttemptCatalog(connect_catalog)
    root = relationship_report.output_root(build['silver_build_id'], build['execution_id'])
    previous = catalog.get_latest_attempt(build['execution_id'], relationship_report.STAGE)
    if previous is not None and _relationship_failure_is_terminal(previous):
        if previous['output_prefix'] != store.uri(f"{root}/{previous['stage_attempt_id']}/"):
            raise ValueError('Terminal relationship attempt belongs to a different output location')
        _fail_relationship_execution(previous)

    frozen = {
        **{key: build[key] for key in (*normalize_report.BUILD_FIELDS, 'silver_bucket', 'code')},
        **{key: pointer[key] for key in ('build_request_ref', 'build_request_sha256')},
        'upstream': _completed_upstream(catalog, pointer, (
            ('lineage', 'LINEAGE', pointer['lineage_stage_attempt_id']),
            ('reconcile', reconcile_report.STAGE, pointer['stage_attempt_id']),
        ), 'relationship resolution'),
        'config': build['config']['resolve_relationships'],
    }
    inputs = relationship_report.load_inputs(store, frozen)
    attempt = catalog.get_or_start_attempt(build['execution_id'], relationship_report.STAGE,
                                           max_attempts=MAX_RELATIONSHIP_ATTEMPTS, output_root=store.uri(root))
    attempt_id = str(attempt['stage_attempt_id'])
    key = f'{root}/{attempt_id}'
    ref = store.uri(key + '/request.json')
    if attempt['output_prefix'] != store.uri(key + '/') or attempt['request_ref'] not in (None, ref):
        raise ValueError('Relationship attempt belongs to a different output or request location')
    expected = {
        **frozen, 'inputs': inputs, 'record_version': 1, 'stage': relationship_report.REQUEST_STAGE,
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'output_key': key,
        'data_output_prefix': build['output_prefix'] + f'{relationship_report.STAGE_LABEL}/{attempt_id}/',
    }
    if attempt['status'] != 'SUCCEEDED':
        requests.get_or_create(key + '/request.json', lambda: expected)
    request, digest = relationship_report.load_request(store, ref)
    if request != expected or attempt['request_sha256'] not in (None, digest):
        raise ValueError('Persisted relationship request differs from its inputs or attempt')
    prepared = {
        **pointer, 'reconcile_stage_attempt_id': frozen['upstream']['reconcile']['stage_attempt_id'],
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'spark_image': build['spark_image'],
        'relationships_request_ref': ref, 'relationships_request_sha256': digest,
    }
    if attempt['status'] == 'SUCCEEDED':
        relationship_report.load_completion(store, request, digest, attempt['checkpoint_ref'], attempt['checkpoint_sha256'])
    else:
        catalog.record_request(attempt_id, request_ref=ref, request_sha256=digest)
        outcome = run_relationships_container(prepared, store, environment)
        if outcome['container_state'] != 'exited' or outcome['exit_code'] != 0:
            failure = _record_spark_failure(store, catalog, prepared, outcome, relationship_report)
            if _relationship_failure_is_terminal(failure):
                _fail_relationship_execution(failure)
            raise RuntimeError(f"Relationship attempt {failure['attempt_no']}/{MAX_RELATIONSHIP_ATTEMPTS} failed | "
                               f"{failure['error_code']} | inspect {failure['error_ref']}")
        artifact = relationship_report.publish_completion(store, prepared, outcome)
        attempt = catalog.mark_succeeded(attempt_id, checkpoint_ref=artifact['ref'], checkpoint_sha256=artifact['sha256'])
    return {
        **prepared, 'relationships_status': 'SUCCEEDED', 'relationships_completion_ref': attempt['checkpoint_ref'],
        'relationships_completion_sha256': attempt['checkpoint_sha256'],
        'pipeline_status': 'RESOLVE_RELATIONSHIPS_COMPLETE',
    }


def _check_parse_failure(attempt: dict) -> None:
    if attempt['status'] != 'FAILED' or (attempt['retryable'] and attempt['attempt_no'] < MAX_PARSE_ATTEMPTS):
        return
    code = 'PARSE_DOCUMENTS_ATTEMPT_BUDGET_EXHAUSTED' if attempt['retryable'] else attempt['error_code']
    BuildCatalog(connect_catalog).fail(str(attempt['execution_id']), error_code=code, error_ref=attempt['error_ref'])
    raise ParseExecutionFailed(f"{code} | inspect {attempt['error_ref']}")


def run_parse_documents(pointer: dict, environment: dict[str, str]) -> dict:
    """Parse the P2-04 catalog after P2-05. Retry only this stage under the existing execution."""
    _, requests, _ = context_for(pointer)
    store = requests.store
    build = _lineage_build(store, pointer)
    catalog = StageAttemptCatalog(connect_catalog)
    root = parse_report.output_root(build['silver_build_id'], build['execution_id'])
    previous = catalog.get_latest_attempt(build['execution_id'], parse_report.STAGE)
    if previous is not None:
        if previous['output_prefix'] != store.uri(f"{root}/{previous['stage_attempt_id']}/"):
            raise ValueError('Parse attempt belongs to another output location')
        _check_parse_failure(previous)

    frozen = {
        **{key: build[key] for key in (*normalize_report.BUILD_FIELDS, 'silver_bucket', 'code')},
        **{key: pointer[key] for key in ('build_request_ref', 'build_request_sha256')},
        'upstream': _completed_upstream(catalog, pointer, (
            ('reconcile', reconcile_report.STAGE, pointer['reconcile_stage_attempt_id']),
        ), 'document parsing'),
        'config': build['config']['parse_documents'],
        'lxml_version': build['dependencies']['lxml'],
    }
    inputs = parse_report.load_inputs(store, frozen)
    attempt = catalog.get_or_start_attempt(build['execution_id'], parse_report.STAGE,
                                           max_attempts=MAX_PARSE_ATTEMPTS, output_root=store.uri(root))
    attempt_id = str(attempt['stage_attempt_id'])
    key = f'{root}/{attempt_id}'
    ref = store.uri(key + '/request.json')
    if attempt['output_prefix'] != store.uri(key + '/') or attempt['request_ref'] not in (None, ref):
        raise ValueError('Parse attempt belongs to a different output or request location')
    expected = {
        **frozen, 'inputs': inputs, 'record_version': 1, 'stage': parse_report.REQUEST_STAGE,
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'output_key': key,
        'data_output_prefix': build['output_prefix'] + f'{parse_report.STAGE_LABEL}/{attempt_id}/',
    }
    if attempt['status'] != 'SUCCEEDED':
        requests.get_or_create(key + '/request.json', lambda: expected)
    request, digest = parse_report.load_request(store, ref)
    if request != expected or attempt['request_sha256'] not in (None, digest):
        raise ValueError('Persisted parse request differs from its inputs or attempt')
    prepared = {
        **pointer, 'relationships_stage_attempt_id': pointer['stage_attempt_id'],
        'stage_attempt_id': attempt_id, 'attempt_no': attempt['attempt_no'], 'spark_image': build['spark_image'],
        'parse_request_ref': ref, 'parse_request_sha256': digest,
    }
    if attempt['status'] == 'SUCCEEDED':
        parse_report.load_completion(store, request, digest, attempt['checkpoint_ref'], attempt['checkpoint_sha256'])
    else:
        catalog.record_request(attempt_id, request_ref=ref, request_sha256=digest)
        outcome = run_parse_container(prepared, store, environment)
        if outcome['container_state'] != 'exited' or outcome['exit_code'] != 0:
            failure = _record_spark_failure(store, catalog, prepared, outcome, parse_report)
            _check_parse_failure(failure)
            raise RuntimeError(f"Parse attempt {failure['attempt_no']}/{MAX_PARSE_ATTEMPTS} failed | "
                               f"{failure['error_code']} | inspect {failure['error_ref']}")
        artifact = parse_report.publish_completion(store, prepared, outcome)
        attempt = catalog.mark_succeeded(attempt_id, checkpoint_ref=artifact['ref'], checkpoint_sha256=artifact['sha256'])
    return {
        **prepared, 'parse_status': 'SUCCEEDED', 'parse_completion_ref': attempt['checkpoint_ref'],
        'parse_completion_sha256': attempt['checkpoint_sha256'], 'pipeline_status': 'PARSE_DOCUMENTS_COMPLETE',
    }


def _published_pointer(prepared: dict, execution: dict) -> dict:
    return {
        **prepared, 'execution_status': execution['status'],
        'silver_manifest_ref': execution['silver_manifest_ref'],
        'silver_manifest_sha256': execution['silver_manifest_sha256'],
        'pipeline_status': 'SILVER_PUBLISHED',
    }


def publish_silver(prepared: dict, parsed: dict | None) -> dict:
    """Join fresh and reused builds. Only a producer writes the manifest."""
    if prepared['execution_status'] in ('REUSED', 'SUCCEEDED'):
        return prepared

    _, requests = stores()
    build = _lineage_build(requests.store, prepared)
    if not parsed or parsed['build_request_sha256'] != prepared['build_request_sha256']:
        raise InvalidTransition('Missing Silver output parsed for this build request')
    silver = Storage(requests.store.client, bucket=build['silver_bucket'])
    artifact = manifest.publish_manifest(requests.store, silver, build, parsed)
    execution = BuildCatalog(connect_catalog).succeed(
        build['execution_id'], manifest_ref=artifact['ref'], manifest_sha256=artifact['sha256'],
        verify_manifest=partial(manifest.verify_manifest, silver),
    )
    return _published_pointer(prepared, execution)


def ensure_silver_projection(pointer: dict) -> dict:
    """Resume a published build's PostgreSQL load on either DAG branch."""
    from silver.projection import load_projection

    build_id = pointer['silver_build_id']
    catalog = BuildCatalog(connect_catalog)
    build = catalog.get_build(build_id)
    if (not build or build['status'] != 'SUCCEEDED'
            or any(build[k] != pointer[k] for k in ('silver_manifest_ref', 'silver_manifest_sha256'))):
        raise InvalidTransition('Projection requires the published manifest of this build')
    ready = {**pointer, 'projection_status': 'SUCCEEDED', 'pipeline_status': 'SILVER_PROJECTION_COMPLETE'}
    if build['projection_status'] == 'SUCCEEDED':
        return ready

    silver = storage('SILVER', os.getenv('MINIO_SILVER_BUCKET', 'silver'))
    ops = Storage(silver.client, bucket=os.getenv('MINIO_OPS_BUCKET', 'ops'))
    catalog.set_projection(build_id, 'RUNNING') #Đánh dấu quá trình nạp dữ liệu Silver vào Postgres
    try:
        catalog.set_projection(build_id, 'SUCCEEDED', load=partial(load_projection, store=silver)) #Bawsrt đầu project dữ liệu từ silver xuống postgres
    except Exception as error:
        # A commit can succeed even if the client never receives its response.
        # If PostgreSQL or evidence storage is unavailable, leave recovery to Airflow.
        current = catalog.get_build(build_id)
        if current['projection_status'] == 'SUCCEEDED':
            return ready
        if current['projection_status'] == 'RUNNING':
            evidence = publish(ops, f'silver-projection/{build_id}/errors/{uuid4().hex}.json', {
                'stage': 'SILVER_PROJECTION', 'status': 'FAILED', 'silver_build_id': build_id,
                'execution_id': pointer['execution_id'], 'silver_manifest_ref': pointer['silver_manifest_ref'],
                'error_type': type(error).__name__, 'sqlstate': getattr(error, 'pgcode', None),
            })
            catalog.set_projection(build_id, 'FAILED', error_ref=evidence['ref'])
        raise
    return ready
