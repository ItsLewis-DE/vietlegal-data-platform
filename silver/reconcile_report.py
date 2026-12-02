"""Frozen input selection and durable evidence for document reconciliation."""
import hashlib
import json
import re
from uuid import UUID

from bronze.storage import Storage
from silver.checks import ReconcileFailure
from silver.normalize import NormalizeFailure
from silver.normalize import STAGE as NORMALIZE_STAGE
from silver.normalize_report import BUILD_FIELDS, TEMPORARY_IO_EXIT, check_dataset, matching
from silver.normalize_report import verify_dataset_bytes as verify_parquet_bytes
from silver.profile_errors import RETRYABLE_CODES, classify_exception as classify_profile_exception
from silver.profile_report import container_identity, load_container_evidence, publish, read_ref

STAGE_LABEL = 'reconcile-documents'
REQUEST_STAGE = 'P2-04_RECONCILE_DOCUMENTS'
JOB_PATH = '/opt/spark/jobs/reconcile_documents.py'
CONTAINER_PREFIX = 'rag-silver-reconcile-documents-'
DATASETS = ('documents', 'source_dispositions', 'quarantine')
INPUTS = ('metadata', 'content', 'metadata_occurrences', 'content_occurrences')
CODE_PATHS = {
    'reconcile_checks': 'silver/checks.py',
    'reconcile_job': 'silver/jobs/reconcile_documents.py',
    'reconcile_io': 'silver/reconcile_report.py',
    'reconcile_entrypoint': 'orchestration/jobs/reconcile_documents.py',
}
STAGE = 'RECONCILE_DOCUMENTS'
UNKNOWN_ERROR = f'{STAGE}_UNKNOWN_ERROR'
TEMPORARY_IO_ERROR = f'{STAGE}_TEMPORARY_IO_ERROR'
_RETRYABLE = {TEMPORARY_IO_ERROR, *(f"{STAGE}_{code.removeprefix('PROFILE_')}" for code in RETRYABLE_CODES)}
_BUILD_REQUEST_FIELDS = ('build_request_ref', 'build_request_sha256')


def settings() -> dict:
    return {'stage': REQUEST_STAGE, 'version': 1, 'join_key': 'id',
            'payload_identity': 'source_locator.row_hash', 'representative': 'minimum_source_locator',
            'occurrence_check': 'per_config_and_locator'}


def classify_failure(code: str) -> dict:
    return {'error_code': code, 'retryable': code in _RETRYABLE}


def classify_exception(error: Exception) -> dict:
    if isinstance(error, ReconcileFailure):
        return classify_failure(error.error_code)
    code = classify_profile_exception(error)['error_code']
    return classify_failure(f"{STAGE}_{code.removeprefix('PROFILE_')}" if code in RETRYABLE_CODES else UNKNOWN_ERROR)


def output_root(silver_build_id: str, execution_id: str) -> str:
    return f'silver-{STAGE_LABEL}/{silver_build_id}/{execution_id}'


def _data_root(request: dict) -> str:
    return (f"s3://{request['silver_bucket']}/builds/{request['silver_build_id']}/"
            f"executions/{request['execution_id']}/")


def _input_prefixes(request: dict) -> dict[str, str]:
    root = _data_root(request)
    normalize = request['upstream']['normalize']['stage_attempt_id']
    lineage = request['upstream']['lineage']['stage_attempt_id']
    return {
        'metadata': f'{root}normalize-metadata/{normalize}/rows/',
        'content': f'{root}lineage/{lineage}/rows/content/',
        'metadata_occurrences': f'{root}lineage/{lineage}/occurrences/metadata/',
        'content_occurrences': f'{root}lineage/{lineage}/occurrences/content/',
    }


def _read_checkpoint(store: Storage, request: dict, name: str, prefix: str, stage: str) -> dict:
    upstream = request['upstream'][name]
    root = f"{prefix}/{request['silver_build_id']}/{request['execution_id']}/{upstream['stage_attempt_id']}"
    if upstream['checkpoint_ref'] != store.uri(root + '/completion.json'):
        raise ValueError(f'Unexpected {name} checkpoint location')
    raw = read_ref(store, upstream['checkpoint_ref'])
    document = json.loads(raw)
    expected = {
        **{field: request[field] for field in (*BUILD_FIELDS, *_BUILD_REQUEST_FIELDS)},
        'stage': stage, 'status': 'SUCCEEDED', 'record_version': 1,
        **{key: upstream[key] for key in ('stage_attempt_id', 'request_ref', 'request_sha256')},
    }
    if hashlib.sha256(raw).hexdigest() != upstream['checkpoint_sha256'] or not matching(document, expected):
        raise ValueError(f'{name} checkpoint differs from its catalog attempt')
    return document


def load_inputs(store: Storage, request: dict) -> dict:
    normalize = _read_checkpoint(store, request, 'normalize', 'silver-normalize-metadata', NORMALIZE_STAGE)
    lineage = _read_checkpoint(store, request, 'lineage', 'silver-lineage', 'SOURCE_LINEAGE')
    inputs = {
        'metadata': normalize['outputs']['metadata']['rows'],
        'content': lineage['outputs']['content']['rows'],
        'metadata_occurrences': lineage['outputs']['metadata']['occurrences'],
        'content_occurrences': lineage['outputs']['content']['occurrences'],
    }
    for name, prefix in _input_prefixes(request).items():
        check_dataset(inputs[name], prefix)
    return inputs


def load_request(store: Storage, ref: str) -> tuple[dict, str]:
    raw = read_ref(store, ref)
    request = json.loads(raw)
    if not matching(request, {'record_version': 1, 'stage': REQUEST_STAGE, 'config': settings()}):
        raise ValueError('Invalid document reconciliation request')
    if (type(request['attempt_no']) is not int or request['attempt_no'] < 1
            or set(request['upstream']) != {'normalize', 'lineage'} or set(request['inputs']) != set(INPUTS)):
        raise ValueError('Invalid reconcile attempt or input selection')
    attempt_ids = [request['execution_id'], request['stage_attempt_id']]
    digests = [request[key] for key in ('silver_build_id', 'input_fingerprint', 'build_request_sha256')]
    for checkpoint in request['upstream'].values():
        attempt_ids.append(checkpoint['stage_attempt_id'])
        digests.extend(checkpoint[key] for key in ('request_sha256', 'checkpoint_sha256'))
    if (any(str(UUID(value)) != value for value in attempt_ids)
            or any(not isinstance(value, str) or re.fullmatch(r'[0-9a-f]{64}', value) is None for value in digests)):
        raise ValueError('Invalid reconcile UUID or hash')
    bucket = request['silver_bucket']
    root = output_root(request['silver_build_id'], request['execution_id'])
    attempt_key = f"{root}/{request['stage_attempt_id']}"
    if request.get('output_key') != attempt_key or ref != store.uri(attempt_key + '/request.json'):
        raise ValueError('Unexpected reconcile request location')
    if (not isinstance(bucket, str) or re.fullmatch(r'[a-z0-9][a-z0-9.-]+', bucket) is None or bucket == store.bucket
            or request['data_output_prefix'] != f"{_data_root(request)}{STAGE_LABEL}/{request['stage_attempt_id']}/"):
        raise ValueError('Unexpected reconcile output location')
    for name, prefix in _input_prefixes(request).items():
        check_dataset(request['inputs'][name], prefix)
    return request, hashlib.sha256(raw).hexdigest()


def verify_dataset_bytes(store: Storage, dataset: dict) -> None:
    try:
        verify_parquet_bytes(store, dataset)
    except NormalizeFailure as error:
        raise ReconcileFailure('PARQUET_BYTES_MISMATCH') from error


def report_identity(request: dict, digest: str) -> dict:
    return {
        **{key: request[key] for key in (*BUILD_FIELDS, *_BUILD_REQUEST_FIELDS, 'stage_attempt_id', 'attempt_no',
                                        'upstream')},
        'stage': STAGE, 'request_sha256': digest,
    }


def load_container_result(store: Storage, pointer: dict, outcome: dict) -> tuple[dict, str, dict, dict, bytes]:
    ref = pointer['reconcile_request_ref']
    request, digest = load_request(store, ref)
    if digest != pointer['reconcile_request_sha256'] or not matching(
        request, {key: pointer[key] for key in ('silver_build_id', 'execution_id', 'stage_attempt_id', 'spark_image')},
    ):
        raise ValueError('Reconcile request differs from the prepared attempt')
    identity = container_identity(request, ref, digest, job_path=JOB_PATH, prefix=CONTAINER_PREFIX)
    result, raw = load_container_evidence(store, request['output_key'], identity, outcome)
    return request, digest, identity, result, raw


def publish_completion(store: Storage, pointer: dict, outcome: dict) -> dict[str, str]:
    request, digest, _, result, result_raw = load_container_result(store, pointer, outcome)
    if result['container_state'] != 'exited' or result['exit_code'] != 0:
        raise ValueError('Reconcile container did not exit successfully')
    root = request['output_key']
    report_raw = store.read_bytes(root + '/report.json')
    report = json.loads(report_raw)
    identity = {**report_identity(request, digest), 'config': request['config'], 'status': 'SUCCEEDED'}
    if not matching(report, identity) or set(report['outputs']) != set(DATASETS):
        raise ValueError('Reconcile report differs from its request')
    output_store = Storage(store.client, bucket=request['silver_bucket'])
    for name, dataset in report['outputs'].items():
        check_dataset(dataset, request['data_output_prefix'] + name + '/')
        verify_dataset_bytes(output_store, dataset)
    for name in ('metadata', 'content'):
        counts = report['source_counts'][name]
        if (any(type(value) is not int or value < 1 for value in counts.values())
                or sum(counts.values()) != request['inputs'][name]['row_count']):
            raise ValueError(f'Reconcile report does not account for all {name} rows')
    statuses = report['document_status_counts']
    if (set(statuses) - {'matched', 'missing_content_in_snapshot', 'content_conflict'}
            or any(type(value) is not int or value < 1 for value in statuses.values())
            or sum(statuses.values()) != report['outputs']['documents']['row_count']
            or sum(statuses.values()) != report['source_counts']['metadata'].get('USED', 0)
            or statuses.get('matched', 0) != report['source_counts']['content'].get('USED', 0)):
        raise ValueError('Reconcile report document counts are inconsistent')
    return publish(store, root + '/completion.json', {
        'record_version': 1, **identity, 'request_ref': pointer['reconcile_request_ref'],
        'container_id': result['container_id'], 'exit_code': 0,
        'container_result_ref': store.uri(root + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(result_raw).hexdigest(),
        'report_ref': store.uri(root + '/report.json'), 'report_sha256': hashlib.sha256(report_raw).hexdigest(),
        'outputs': report['outputs'],
    })


def load_completion(store: Storage, request: dict, digest: str, ref: str, sha256: str) -> None:
    if ref != store.uri(request['output_key'] + '/completion.json'):
        raise ValueError('Unexpected reconcile checkpoint location')
    raw = read_ref(store, ref)
    if hashlib.sha256(raw).hexdigest() != sha256 or not matching(
        json.loads(raw), {**report_identity(request, digest), 'record_version': 1, 'status': 'SUCCEEDED'},
    ):
        raise ValueError('Reconcile checkpoint differs from the catalog')
