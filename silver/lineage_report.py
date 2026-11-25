"""Durable requests, evidence and checkpoints for the independent LINEAGE stage."""
import hashlib
import json
import re
from urllib.parse import urlsplit
from uuid import UUID

from bronze.storage import Storage
from silver.lineage import CONFIG_KEYS, LineageFailure, content_hash, settings, validate_inputs
from silver.profile_errors import classify_exception as classify_profile_exception
from silver.profile_report import (
    container_identity, load_container_evidence, load_completion as load_profile_completion,
    load_request as load_profile_request, publish, read_ref,
)

JOB_PATH = '/opt/spark/jobs/source_lineage.py'
CONTAINER_PREFIX = 'rag-silver-lineage-'
RETRYABLE_CODES = {'LINEAGE_IO_TIMEOUT', 'LINEAGE_CONNECTION_ERROR',
                   'LINEAGE_STORAGE_THROTTLED', 'LINEAGE_STORAGE_UNAVAILABLE'}


def classify_failure(error_code: str) -> dict:
    return {'error_code': error_code, 'retryable': error_code in RETRYABLE_CODES}


def classify_exception(error: Exception) -> dict:
    if isinstance(error, LineageFailure):
        return classify_failure(error.error_code)
    code = classify_profile_exception(error)['error_code']
    return classify_failure(code.replace('PROFILE_', 'LINEAGE_', 1)
                            if code.startswith('PROFILE_') else 'SOURCE_LINEAGE_UNKNOWN_ERROR')


def load_request(store: Storage, ref: str) -> tuple[dict, str]:
    raw = read_ref(store, ref)
    request = json.loads(raw)
    if (not isinstance(request, dict) or request.get('record_version') != 1
            or request.get('stage') != 'P2-02_SOURCE_LINEAGE' or request.get('config') != settings()):
        raise ValueError('Invalid source lineage request')
    for key in ('execution_id', 'stage_attempt_id', 'profile_stage_attempt_id'):
        if str(UUID(request[key])) != request[key]:
            raise ValueError('Noncanonical lineage execution/attempt UUID')
    if type(request['attempt_no']) is not int or request['attempt_no'] < 1:
        raise ValueError('Invalid lineage attempt number')
    for key in ('silver_build_id', 'input_fingerprint', 'build_request_sha256',
                'profile_request_sha256', 'profile_completion_sha256'):
        if not isinstance(request[key], str) or re.fullmatch(r'[0-9a-f]{64}', request[key]) is None:
            raise ValueError('Invalid lineage identity/hash')
    root = f"silver-lineage/{request['silver_build_id']}/{request['execution_id']}/{request['stage_attempt_id']}"
    expected_output = (f"s3://{request['silver_bucket']}/builds/{request['silver_build_id']}/executions/"
                       f"{request['execution_id']}/lineage/{request['stage_attempt_id']}/")
    if (request['output_key'] != root or ref != store.uri(root + '/request.json')
            or request['data_output_prefix'] != expected_output
            or request['silver_bucket'] in {request['bronze_bucket'], store.bucket}):
        raise ValueError('Unexpected lineage output location')
    validate_inputs(request['inputs'], request['bronze_bucket'])
    return request, hashlib.sha256(raw).hexdigest()


def verify_profile_gate(store: Storage, request: dict) -> dict:
    """Bind profile completion to the same frozen build/input, not just a status flag."""
    build_raw = read_ref(store, request['build_request_ref'])
    if hashlib.sha256(build_raw).hexdigest() != request['build_request_sha256']:
        raise ValueError('Lineage build request hash mismatch')
    build = json.loads(build_raw)
    for field in ('silver_build_id', 'execution_id', 'snapshot_id', 'input_fingerprint',
                  'bronze_run_id', 'bronze_bucket', 'inputs', 'code', 'dependencies', 'spark_image', 'spark_version'):
        if build[field] != request[field]:
            raise ValueError(f'Lineage build differs in {field}')
    if request['config'] != build['config']['lineage']:
        raise ValueError('Lineage config differs from the frozen build')
    if ('data_output_prefix' in request
            and request['data_output_prefix'] != build['output_prefix'] + f"lineage/{request['stage_attempt_id']}/"):
        raise ValueError('Lineage output differs from the frozen execution prefix')
    profile_pointer = {
        **request, 'stage_attempt_id': request['profile_stage_attempt_id'],
    }
    profile, _ = load_profile_request(store, request['profile_request_ref'])
    if (profile['build_request_ref'] != request['build_request_ref']
            or profile['build_request_sha256'] != request['build_request_sha256']
            or profile['inputs'] != request['inputs'] or profile['config'] != build['config']
            or profile['code'] != build['code'] or profile['dependencies'] != request['dependencies']):
        raise ValueError('Profile belongs to a different input/code/config')
    checkpoint = load_profile_completion(store, profile_pointer, request['profile_completion_ref'],
                                         request['profile_completion_sha256'])
    if (checkpoint['input_fingerprint'] != request['input_fingerprint']
            or checkpoint['snapshot_id'] != request['snapshot_id']):
        raise ValueError('Profile checkpoint belongs to different source inputs')
    return checkpoint


def load_container_result(
    store: Storage, pointer: dict, outcome: dict | None = None,
) -> tuple[dict, str, dict, dict, bytes]:
    ref = pointer['lineage_request_ref']
    request, digest = load_request(store, ref)
    if digest != pointer['lineage_request_sha256']:
        raise ValueError('Lineage request hash differs from the catalog attempt')
    for key in ('silver_build_id', 'execution_id', 'stage_attempt_id', 'spark_image'):
        if pointer[key] != request[key]:
            raise ValueError(f'Lineage pointer differs in {key}')
    identity = container_identity(request, ref, digest, job_path=JOB_PATH, prefix=CONTAINER_PREFIX)
    result, raw = load_container_evidence(store, request['output_key'], identity, outcome)
    return request, digest, identity, result, raw


def verify_report(store: Storage, request: dict, digest: str) -> tuple[dict, dict]:
    """Check all six datasets and their exact object inventories, not a prefix rename."""
    key = request['output_key'] + '/report.json'
    raw = store.read_bytes(key)
    report = json.loads(raw)
    expected = {key: request[key] for key in ('silver_build_id', 'execution_id', 'stage_attempt_id', 'input_fingerprint')}
    expected.update(stage='SOURCE_LINEAGE', status='SUCCEEDED', request_sha256=digest,
                    inputs=request['inputs'], config=request['config'])
    if (not isinstance(report, dict) or any(report.get(k) != v for k, v in expected.items())
            or not isinstance(report.get('configs'), dict) or set(report['configs']) != set(CONFIG_KEYS)):
        raise ValueError('Lineage report does not match its request')
    output = Storage(store.client, bucket=request['silver_bucket'])
    seen = set()
    for name, entry in report['configs'].items():
        for field in ('source_rows', 'output_rows', 'locator_groups', 'duplicate_occurrences', 'occurrence_sum'):
            if type(entry.get(field)) is not int or entry[field] < 0:
                raise ValueError('Invalid lineage reconciliation metrics')
        if (entry['source_rows'] != entry['output_rows'] or entry['occurrence_sum'] != entry['output_rows']
                or entry['duplicate_occurrences'] != entry['output_rows'] - entry['locator_groups']):
            raise ValueError('Lineage output loses or multiplies source occurrences')
        for dataset in ('rows', 'occurrences'):
            data = entry[dataset]
            prefix = request['data_output_prefix'] + f'{dataset}/{name}/'
            count = entry['output_rows'] if dataset == 'rows' else entry['locator_groups']
            if (data['prefix'] != prefix or type(data['row_count']) is not int or data['row_count'] != count
                    or data['schema_sha256'] != content_hash(data['schema'])
                    or not isinstance(data['files'], list) or not data['files']):
                raise ValueError('Invalid lineage dataset evidence')
            for item in data['files']:
                uri = urlsplit(item['ref'])
                if (not item['ref'].startswith(prefix) or uri.scheme != 's3' or uri.netloc != output.bucket
                        or uri.username or uri.query or uri.fragment or '..' in uri.path.split('/')
                        or not uri.path.endswith('.parquet') or item['ref'] in seen
                        or type(item['size_bytes']) is not int or item['size_bytes'] < 1):
                    raise ValueError('Unexpected lineage output object')
                seen.add(item['ref'])
                actual, size = hashlib.sha256(), 0
                for chunk in output.iter_bytes(uri.path.removeprefix('/')):
                    size += len(chunk)
                    actual.update(chunk)
                if size != item['size_bytes'] or actual.hexdigest() != item['sha256']:
                    raise ValueError('Lineage output bytes differ from the job report')
    return report, {'ref': store.uri(key), 'sha256': hashlib.sha256(raw).hexdigest()}


def _completion(store: Storage, pointer: dict, outcome: dict | None = None) -> tuple[dict, dict]:
    request, digest, _, result, raw = load_container_result(store, pointer, outcome)
    if result['container_state'] != 'exited' or result['exit_code'] != 0:
        raise ValueError('Lineage container did not exit successfully')
    report, artifact = verify_report(store, request, digest)
    document = {
        'record_version': 1, 'stage': 'SOURCE_LINEAGE', 'status': 'SUCCEEDED',
        **{key: request[key] for key in ('silver_build_id', 'execution_id', 'stage_attempt_id',
                                       'attempt_no', 'snapshot_id', 'input_fingerprint',
                                       'profile_completion_ref', 'profile_completion_sha256',
                                       'build_request_ref', 'build_request_sha256', 'spark_image', 'spark_version')},
        'request_ref': pointer['lineage_request_ref'], 'request_sha256': digest,
        'code_sha256': content_hash(request['code']), 'config_sha256': content_hash(request['config']),
        'dependencies_sha256': content_hash(request['dependencies']),
        'container_id': result['container_id'], 'exit_code': 0,
        'container_result_ref': store.uri(request['output_key'] + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(raw).hexdigest(),
        'report_ref': artifact['ref'], 'report_sha256': artifact['sha256'],
        'outputs': {name: {key: entry[key] for key in ('rows', 'occurrences')}
                    for name, entry in report['configs'].items()},
    }
    return request, document


def publish_completion(store: Storage, pointer: dict, outcome: dict) -> dict[str, str]:
    request, document = _completion(store, pointer, outcome)
    return publish(store, request['output_key'] + '/completion.json', document)


def load_completion(store: Storage, pointer: dict, ref: str, digest: str) -> dict:
    request, expected = _completion(store, pointer)
    if ref != store.uri(request['output_key'] + '/completion.json'):
        raise ValueError('Unexpected lineage checkpoint location')
    raw = read_ref(store, ref)
    if hashlib.sha256(raw).hexdigest() != digest or json.loads(raw) != expected:
        raise ValueError('Lineage checkpoint differs from its catalog/evidence')
    return expected
