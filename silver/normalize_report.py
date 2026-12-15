"""Frozen inputs, reports and checkpoints for metadata normalization."""
import hashlib
import json
import re
from urllib.parse import urlsplit
from uuid import UUID

from bronze.storage import Storage
from silver.lineage import content_hash
from silver.normalize import (
    DATE_COLUMNS, DATE_STATUSES, ID_STATUSES, REQUEST_STAGE, STAGE, TEXT_COLUMNS,
    NormalizeFailure, settings,
)
from silver.profile_errors import RETRYABLE_CODES, classify_exception as classify_profile_exception
from silver.profile_report import container_identity, load_container_evidence, publish, read_ref

JOB_PATH = '/opt/spark/jobs/normalize_metadata.py'
CONTAINER_PREFIX = 'rag-silver-normalize-metadata-'
UNKNOWN_ERROR = 'NORMALIZE_METADATA_UNKNOWN_ERROR'
TEMPORARY_IO_ERROR = 'NORMALIZE_METADATA_TEMPORARY_IO_ERROR'
TEMPORARY_IO_EXIT = 75
_RETRYABLE = {TEMPORARY_IO_ERROR, *(code.replace('PROFILE_', 'NORMALIZE_METADATA_', 1) for code in RETRYABLE_CODES)}

BUILD_FIELDS = ('silver_build_id', 'execution_id', 'snapshot_id', 'input_fingerprint',
                'spark_image', 'spark_version')
LINEAGE_FIELDS = ('lineage_stage_attempt_id', 'lineage_request_ref', 'lineage_request_sha256',
                  'lineage_completion_ref', 'lineage_completion_sha256')


def classify_failure(code: str) -> dict:
    return {'error_code': code, 'retryable': code in _RETRYABLE}


def classify_exception(error: Exception) -> dict:
    if isinstance(error, NormalizeFailure):
        return classify_failure(error.error_code)
    code = classify_profile_exception(error)['error_code']
    return classify_failure(code.replace('PROFILE_', 'NORMALIZE_METADATA_', 1)
                            if code in RETRYABLE_CODES else UNKNOWN_ERROR)


def matching(document: object, expected: dict) -> bool:
    return isinstance(document, dict) and all(document.get(key) == value for key, value in expected.items())


def _is_hash(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value) is not None


def check_dataset(dataset: dict, prefix: str, *, shard_count: int | None = None) -> None:
    if (not isinstance(dataset, dict) or dataset.get('prefix') != prefix
            or type(dataset.get('row_count')) is not int or dataset['row_count'] < 0
            or not isinstance(dataset.get('schema'), dict)
            or dataset.get('schema_sha256') != content_hash(dataset['schema'])
            or not isinstance(dataset.get('files'), list) or not dataset['files']):
        raise ValueError('Invalid Parquet dataset evidence')
    seen = set()
    for item in dataset['files']:
        ref = item['ref']
        relative = ref.removeprefix(prefix)
        parts = urlsplit(ref)
        if shard_count is not None:
            match = re.fullmatch(r'shard_id=(0|[1-9][0-9]*)/([^/]+\.parquet)', relative)
            if not match or int(match[1]) >= shard_count:
                raise ValueError('Invalid Parquet shard location')
            relative = match[2]
        if (not ref.startswith(prefix) or '/' in relative or not relative.endswith('.parquet')
                or parts.query or parts.fragment or ref in seen
                or type(item.get('size_bytes')) is not int or item['size_bytes'] < 1
                or not _is_hash(item.get('sha256'))):
            raise ValueError('Unexpected Parquet object')
        seen.add(ref)


def verify_dataset_bytes(store: Storage, dataset: dict) -> None:
    for item in dataset['files']:
        key = urlsplit(item['ref']).path.removeprefix('/')
        digest, size = hashlib.sha256(), 0
        for chunk in store.iter_bytes(key):
            digest.update(chunk)
            size += len(chunk)
        if size != item['size_bytes'] or digest.hexdigest() != item['sha256']:
            raise NormalizeFailure('NORMALIZE_METADATA_PARQUET_BYTES_MISMATCH')


def load_metadata_input(store: Storage, request: dict) -> dict:
    """Select only metadata rows from the committed LINEAGE checkpoint."""
    lineage_id = request['lineage_stage_attempt_id']
    build_id, execution_id = request['silver_build_id'], request['execution_id']
    root = f'silver-lineage/{build_id}/{execution_id}/{lineage_id}'
    if (request['lineage_completion_ref'] != store.uri(root + '/completion.json')
            or request['lineage_request_ref'] != store.uri(root + '/request.json')):
        raise ValueError('Unexpected lineage checkpoint/request location')
    raw = read_ref(store, request['lineage_completion_ref'])
    checkpoint = json.loads(raw)
    expected = {
        **{field: request[field] for field in BUILD_FIELDS},
        'record_version': 1, 'stage': 'SOURCE_LINEAGE', 'status': 'SUCCEEDED',
        'stage_attempt_id': lineage_id,
        'request_ref': request['lineage_request_ref'], 'request_sha256': request['lineage_request_sha256'],
        'build_request_ref': request['build_request_ref'], 'build_request_sha256': request['build_request_sha256'],
    }
    if hashlib.sha256(raw).hexdigest() != request['lineage_completion_sha256'] or not matching(checkpoint, expected):
        raise ValueError('Lineage checkpoint differs from the prepared execution')
    dataset = checkpoint['outputs']['metadata']['rows']
    check_dataset(dataset, f"s3://{request['silver_bucket']}/builds/{build_id}/executions/{execution_id}/"
                            f'lineage/{lineage_id}/rows/metadata/')
    return dataset


def load_request(store: Storage, ref: str) -> tuple[dict, str]:
    raw = read_ref(store, ref)
    request = json.loads(raw)
    if not matching(request, {'record_version': 1, 'stage': REQUEST_STAGE, 'config': settings()}):
        raise ValueError('Invalid normalize metadata request')
    for key in ('execution_id', 'stage_attempt_id', 'lineage_stage_attempt_id'):
        if str(UUID(request[key])) != request[key]:
            raise ValueError('Noncanonical normalize execution/attempt UUID')
    if type(request['attempt_no']) is not int or request['attempt_no'] < 1:
        raise ValueError('Invalid normalize attempt number')
    if any(not _is_hash(request[key]) for key in ('silver_build_id', 'input_fingerprint',
                                                  'build_request_sha256', 'lineage_request_sha256',
                                                  'lineage_completion_sha256')):
        raise ValueError('Invalid normalize identity/hash')
    build_id, execution_id, attempt_id = (request[key] for key in
                                         ('silver_build_id', 'execution_id', 'stage_attempt_id'))
    root = f'silver-normalize-metadata/{build_id}/{execution_id}/{attempt_id}'
    bucket = request['silver_bucket']
    prefix = f's3://{bucket}/builds/{build_id}/executions/{execution_id}/'
    if (request['output_key'] != root or ref != store.uri(root + '/request.json')
            or not isinstance(bucket, str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]+', bucket)
            or bucket == store.bucket or request['data_output_prefix'] != f'{prefix}normalize-metadata/{attempt_id}/'):
        raise ValueError('Unexpected normalize output location')
    check_dataset(request['metadata_input'], f"{prefix}lineage/{request['lineage_stage_attempt_id']}/rows/metadata/")
    return request, hashlib.sha256(raw).hexdigest()


def load_container_result(
    store: Storage, pointer: dict, outcome: dict,
) -> tuple[dict, str, dict, dict, bytes]:
    ref = pointer['normalize_request_ref']
    request, digest = load_request(store, ref)
    if digest != pointer['normalize_request_sha256'] or not matching(
        request, {key: pointer[key] for key in ('silver_build_id', 'execution_id', 'stage_attempt_id', 'spark_image')},
    ):
        raise ValueError('Normalize request differs from the prepared attempt')
    identity = container_identity(request, ref, digest, job_path=JOB_PATH, prefix=CONTAINER_PREFIX)
    result, raw = load_container_evidence(store, request['output_key'], identity, outcome)
    return request, digest, identity, result, raw


def report_identity(request: dict, digest: str) -> dict:
    return {
        **{key: request[key] for key in (*BUILD_FIELDS, *LINEAGE_FIELDS, 'stage_attempt_id', 'attempt_no')},
        'stage': STAGE, 'request_sha256': digest,
    }


def _counts_match(counts: object, statuses: tuple[str, ...], total: int) -> bool:
    return (isinstance(counts, dict) and set(counts) == set(statuses)
            and all(type(count) is int and count >= 0 for count in counts.values())
            and sum(counts.values()) == total)


def publish_completion(store: Storage, pointer: dict, outcome: dict) -> dict[str, str]:
    request, digest, _, result, raw_result = load_container_result(store, pointer, outcome)
    if result['container_state'] != 'exited' or result['exit_code'] != 0:
        raise ValueError('Normalize container did not exit successfully')
    root = request['output_key']
    raw = store.read_bytes(root + '/report.json')
    report = json.loads(raw)
    expected = {**report_identity(request, digest), 'status': 'SUCCEEDED', 'config': request['config']}
    if not matching(report, expected):
        raise ValueError('Normalize report differs from the request')
    count = request['metadata_input']['row_count']
    rows = report['rows']
    check_dataset(rows, request['data_output_prefix'] + 'rows/')
    if (type(report.get('source_rows')) is not int or report['source_rows'] != count or rows['row_count'] != count
            or not _counts_match(report['id_status_counts'], ID_STATUSES, count)
            or set(report['date_status_counts']) != set(DATE_COLUMNS)
            or any(not _counts_match(counts, DATE_STATUSES, count) for counts in report['date_status_counts'].values())
            ):
        raise ValueError('Normalize report does not reconcile with lineage row counts')
    verify_dataset_bytes(Storage(store.client, bucket=request['silver_bucket']), rows)
    return publish(store, root + '/completion.json', {
        'record_version': 1, **expected, 'request_ref': pointer['normalize_request_ref'],
        'build_request_ref': request['build_request_ref'], 'build_request_sha256': request['build_request_sha256'],
        'container_id': result['container_id'], 'exit_code': 0,
        'container_result_ref': store.uri(root + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(raw_result).hexdigest(),
        'report_ref': store.uri(root + '/report.json'), 'report_sha256': hashlib.sha256(raw).hexdigest(),
        'outputs': {'metadata': {'rows': rows}},
    })


def load_completion(store: Storage, request: dict, digest: str, ref: str, sha256: str) -> None:
    if ref != store.uri(request['output_key'] + '/completion.json'):
        raise ValueError('Unexpected normalize checkpoint location')
    raw = read_ref(store, ref)
    if hashlib.sha256(raw).hexdigest() != sha256 or not matching(
        json.loads(raw), {**report_identity(request, digest), 'record_version': 1, 'status': 'SUCCEEDED'},
    ):
        raise ValueError('Normalize checkpoint differs from the catalog')
