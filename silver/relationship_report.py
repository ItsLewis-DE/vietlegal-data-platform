"""Input selection, request validation and checkpoint publication for P2-05."""
import hashlib
import json
import re
from uuid import UUID

from bronze.storage import Storage
from silver import reconcile_report
from silver.checks import ReconcileFailure
from silver.normalize import NormalizeFailure
from silver.normalize_report import BUILD_FIELDS, TEMPORARY_IO_EXIT, check_dataset, matching, verify_dataset_bytes
from silver.profile_errors import RETRYABLE_CODES, classify_exception as classify_profile_exception
from silver.profile_report import container_identity, load_container_evidence, publish, read_ref

STAGE = 'RESOLVE_RELATIONSHIPS'
STAGE_LABEL = 'resolve-relationships'
REQUEST_STAGE = 'P2-05_RESOLVE_RELATIONSHIPS'
JOB_PATH = '/opt/spark/jobs/resolve_relationships.py'
CONTAINER_PREFIX = 'rag-silver-resolve-relationships-'
DATASETS = ('relationships', 'quarantine')
RESOLUTIONS = {'resolved', 'blocked_by_metadata_conflict', 'outside_catalog'}
CODE_PATHS = {
    'relationships_job': 'silver/jobs/resolve_relationships.py',
    'relationships_io': 'silver/relationship_report.py',
    'relationships_entrypoint': 'orchestration/jobs/resolve_relationships.py',
}
UNKNOWN_ERROR = f'{STAGE}_UNKNOWN_ERROR'
TEMPORARY_IO_ERROR = f'{STAGE}_TEMPORARY_IO_ERROR'
_RETRYABLE = {TEMPORARY_IO_ERROR, *(f"{STAGE}_{code.removeprefix('PROFILE_')}" for code in RETRYABLE_CODES)}
_IDENTITY_FIELDS = (*BUILD_FIELDS, 'build_request_ref', 'build_request_sha256', 'stage_attempt_id',
                    'attempt_no', 'upstream')


class RelationshipFailure(RuntimeError):
    def __init__(self, reason: str):
        self.error_code = f'{STAGE}_{reason}'
        super().__init__(self.error_code)


def settings() -> dict:
    return {
        'stage': REQUEST_STAGE, 'version': 1, 'direction': ['doc_id', 'other_doc_id'],
        'endpoint_matching': 'exact_string_in_full_catalog', 'preserve_raw_label': True,
        'occurrence_check': 'per_locator', 'target_sample_status': 'not_evaluated',
    }


def classify_failure(code: str) -> dict:
    return {'error_code': code, 'retryable': code in _RETRYABLE}


def classify_exception(error: Exception) -> dict:
    if isinstance(error, RelationshipFailure):
        return classify_failure(error.error_code)
    if isinstance(error, NormalizeFailure):
        return classify_failure(f"{STAGE}_{error.error_code.removeprefix('NORMALIZE_METADATA_')}")
    if isinstance(error, ReconcileFailure):
        return classify_failure(f"{STAGE}_{error.error_code.removeprefix('RECONCILE_DOCUMENTS_')}")
    code = classify_profile_exception(error)['error_code']
    return classify_failure(f"{STAGE}_{code.removeprefix('PROFILE_')}" if code in RETRYABLE_CODES else UNKNOWN_ERROR)


def output_root(silver_build_id: str, execution_id: str) -> str:
    return f'silver-{STAGE_LABEL}/{silver_build_id}/{execution_id}'


def _data_root(request: dict) -> str:
    return (f"s3://{request['silver_bucket']}/builds/{request['silver_build_id']}/"
            f"executions/{request['execution_id']}/")


def _input_prefixes(request: dict) -> dict[str, str]:
    root = _data_root(request)
    lineage = request['upstream']['lineage']['stage_attempt_id']
    reconcile = request['upstream']['reconcile']['stage_attempt_id']
    return {
        'relationships': f'{root}lineage/{lineage}/rows/relationships/',
        'occurrences': f'{root}lineage/{lineage}/occurrences/relationships/',
        'documents': f'{root}{reconcile_report.STAGE_LABEL}/{reconcile}/documents/',
        'source_dispositions': f'{root}{reconcile_report.STAGE_LABEL}/{reconcile}/source_dispositions/',
    }


def load_inputs(store: Storage, request: dict) -> dict:
    lineage = reconcile_report.read_checkpoint(store, request, 'lineage', 'silver-lineage', 'SOURCE_LINEAGE')
    reconcile = reconcile_report.read_checkpoint(
        store, request, 'reconcile', f'silver-{reconcile_report.STAGE_LABEL}', reconcile_report.STAGE,
    )
    edges = lineage['outputs']['relationships']
    inputs = {'relationships': edges['rows'], 'occurrences': edges['occurrences'],
              **{name: reconcile['outputs'][name] for name in ('documents', 'source_dispositions')}}
    for name, prefix in _input_prefixes(request).items():
        check_dataset(inputs[name], prefix)
    return inputs


def load_request(store: Storage, ref: str) -> tuple[dict, str]:
    raw = read_ref(store, ref)
    request = json.loads(raw)
    if not matching(request, {'record_version': 1, 'stage': REQUEST_STAGE, 'config': settings()}):
        raise ValueError('Invalid relationship resolution request')
    if (type(request['attempt_no']) is not int or request['attempt_no'] < 1
            or set(request['upstream']) != {'lineage', 'reconcile'}):
        raise ValueError('Invalid relationship attempt or upstream selection')
    attempt_ids = [request['execution_id'], request['stage_attempt_id']]
    digests = [request[key] for key in ('silver_build_id', 'input_fingerprint', 'build_request_sha256')]
    for checkpoint in request['upstream'].values():
        attempt_ids.append(checkpoint['stage_attempt_id'])
        digests.extend(checkpoint[key] for key in ('request_sha256', 'checkpoint_sha256'))
    if (any(str(UUID(value)) != value for value in attempt_ids)
            or any(not isinstance(value, str) or re.fullmatch(r'[0-9a-f]{64}', value) is None for value in digests)):
        raise ValueError('Invalid relationship UUID or hash')
    bucket = request['silver_bucket']
    root = output_root(request['silver_build_id'], request['execution_id'])
    attempt_key = f"{root}/{request['stage_attempt_id']}"
    if (request.get('output_key') != attempt_key or ref != store.uri(attempt_key + '/request.json')
            or not isinstance(bucket, str) or re.fullmatch(r'[a-z0-9][a-z0-9.-]+', bucket) is None
            or bucket == store.bucket
            or request['data_output_prefix'] != f"{_data_root(request)}{STAGE_LABEL}/{request['stage_attempt_id']}/"):
        raise ValueError('Unexpected relationship request or output location')
    prefixes = _input_prefixes(request)
    if set(request['inputs']) != set(prefixes):
        raise ValueError('Invalid relationship dataset selection')
    for name, prefix in prefixes.items():
        check_dataset(request['inputs'][name], prefix)
    return request, hashlib.sha256(raw).hexdigest()


def report_identity(request: dict, digest: str) -> dict:
    return {**{key: request[key] for key in _IDENTITY_FIELDS}, 'stage': STAGE, 'request_sha256': digest}


def load_container_result(store: Storage, pointer: dict, outcome: dict) -> tuple[dict, str, dict, dict, bytes]:
    ref = pointer['relationships_request_ref']
    request, digest = load_request(store, ref)
    fields = {key: pointer[key] for key in ('silver_build_id', 'execution_id', 'stage_attempt_id', 'spark_image')}
    if digest != pointer['relationships_request_sha256'] or not matching(request, fields):
        raise ValueError('Relationship request differs from the prepared attempt')
    identity = container_identity(request, ref, digest, job_path=JOB_PATH, prefix=CONTAINER_PREFIX)
    result, raw = load_container_evidence(store, request['output_key'], identity, outcome)
    return request, digest, identity, result, raw


def _verify_counts(report: dict, expected_rows: int) -> None:
    totals = report['occurrence_counts']
    if (set(totals) != set(DATASETS) or any(type(n) is not int or n < 0 for n in totals.values())
            or sum(totals.values()) != expected_rows
            or any(not (bool(totals[key]) == bool(report['outputs'][key]['row_count'])
                        and report['outputs'][key]['row_count'] <= totals[key]) for key in DATASETS)):
        raise ValueError('Relationship report does not account for all source occurrences')
    reasons = report['quarantine_reason_counts']
    if (any(type(n) is not int or n < 1 for n in reasons.values()) or sum(reasons.values()) != totals['quarantine']):
        raise ValueError('Invalid relationship quarantine totals')
    labels = report['relationship_label_counts']
    if (any(not label.strip() or type(n) is not int or n < 1 for label, n in labels.items())
            or sum(labels.values()) != totals['relationships']):
        raise ValueError('Invalid relationship label totals')
    for field in ('source_resolution_counts', 'target_resolution_counts'):
        counts = report[field]
        if (set(counts) - RESOLUTIONS or any(type(n) is not int or n < 1 for n in counts.values())
                or sum(counts.values()) != totals['relationships']):
            raise ValueError(f'Invalid relationship {field}')


def publish_completion(store: Storage, pointer: dict, outcome: dict) -> dict[str, str]:
    request, digest, _, result, result_raw = load_container_result(store, pointer, outcome)
    if result['container_state'] != 'exited' or result['exit_code'] != 0:
        raise ValueError('Relationship container did not exit successfully')
    root = request['output_key']
    report_raw = store.read_bytes(root + '/report.json')
    report = json.loads(report_raw)
    identity = {**report_identity(request, digest), 'config': request['config'], 'status': 'SUCCEEDED'}
    if not matching(report, identity) or set(report['outputs']) != set(DATASETS):
        raise ValueError('Relationship report differs from its request')
    output_store = Storage(store.client, bucket=request['silver_bucket'])
    for name, dataset in report['outputs'].items():
        check_dataset(dataset, request['data_output_prefix'] + name + '/')
        verify_dataset_bytes(output_store, dataset)
    _verify_counts(report, request['inputs']['relationships']['row_count'])
    return publish(store, root + '/completion.json', {
        'record_version': 1, **identity, 'request_ref': pointer['relationships_request_ref'],
        'container_id': result['container_id'], 'exit_code': 0,
        'container_result_ref': store.uri(root + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(result_raw).hexdigest(),
        'report_ref': store.uri(root + '/report.json'), 'report_sha256': hashlib.sha256(report_raw).hexdigest(),
        'outputs': report['outputs'],
    })


def load_completion(store: Storage, request: dict, digest: str, ref: str, sha256: str) -> None:
    if ref != store.uri(request['output_key'] + '/completion.json'):
        raise ValueError('Unexpected relationship checkpoint location')
    raw = read_ref(store, ref)
    if hashlib.sha256(raw).hexdigest() != sha256 or not matching(
        json.loads(raw), {**report_identity(request, digest), 'record_version': 1, 'status': 'SUCCEEDED'},
    ):
        raise ValueError('Relationship checkpoint differs from the catalog')
