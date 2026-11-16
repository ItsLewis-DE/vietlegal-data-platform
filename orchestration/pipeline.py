from dataclasses import asdict
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import boto3
from botocore.config import Config

from bronze.download import download_ingestion
from bronze.plan import plan_ingestion
from bronze.source import RUN_PATTERN, load_config, pin_source
from bronze.storage import Storage
from silver.builds import BuildCatalog
from silver.db import connect_catalog
from silver.identity import canonical_bytes, make_build_spec
from silver.lookup import lookup_build
from orchestration.requests import RequestStore
from silver.jobs.profile import settings as profile_settings
from silver.profile_report import load_request, verify_summary, publish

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
    allowed = {'bronze_run_id', 'max_attempts', 'max_concurrent_files', 'max_attempts_per_file', 'max_concurrent_configs'}
    if set(conf) - allowed:
        raise ValueError('Unsupported DAG configuration fields')
    for key in allowed - {'bronze_run_id'}:
        if key in conf and (type(conf[key]) is not int or conf[key] < 1):
            raise ValueError(f'{key} must be a positive integer')
    profile_settings(conf.get('max_concurrent_configs', 2))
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
    config = profile_settings(context['settings'].get('max_concurrent_configs', 2))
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
        for field, expected in {
            'silver_build_id': spec.silver_build_id, 'input_fingerprint': spec.input_fingerprint,
            'inputs': inputs, 'profile_code': profile_code, 'config': config,
            'report_ref': report_ref, 'dependencies': dependencies,
            'spark_image': os.getenv('SPARK_IMAGE', 'rag-office-spark:4.1.1'),
        }.items():
            if request.get(field) != expected:
                raise ValueError('Saved profiling request differs; use its original image/config or a new DAG run')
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
        requests.get_or_create(key.removesuffix('.json') + '-prepared.json', lambda: summary)
        return summary
    raise RuntimeError('Silver attempt budget exhausted')


def finish_profile(pointer):
    """Accept reports only after the matching container has definitively exited."""
    import docker
    if not isinstance(pointer, dict) or 'execution_id' not in pointer:
        raise ValueError('No prepared profiling execution')
    client = docker.from_env()
    try:
        container = client.containers.get(f"rag-silver-{pointer['execution_id']}")
        container.reload()
        if (container.labels.get('rag-office.execution_id') != pointer['execution_id']
                or container.status not in {'exited', 'dead'}):
            raise RuntimeError('Profiling job state is unknown or still active; no automatic failure/takeover')
        exit_code = container.attrs['State']['ExitCode']
    finally:
        client.close()
    _, requests, _ = context_for(pointer)
    request, digest = load_request(requests.store, pointer['profile_request_ref'])
    try:
        if exit_code != 0:
            raise ValueError('Profiling container failed')
        checked = verify_summary(requests.store, request, digest)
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
    return {**pointer, **checked, 'pipeline_status': 'SOURCE_PROFILE_COMPLETE', 'transform_launched': True}
