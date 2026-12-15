"""P3-05 scope, input evidence and per-attempt parse checkpoints."""
import hashlib
import json
import os
from pathlib import Path
import re
from uuid import UUID

from bronze.storage import Storage
from silver import reconcile_report
from silver.identity import canonical_bytes
from silver.normalize import NormalizeFailure
from silver.normalize_report import BUILD_FIELDS, TEMPORARY_IO_EXIT, check_dataset, matching, verify_dataset_bytes
from silver.parser.artifacts import make_parser_spec
from silver.profile_errors import RETRYABLE_CODES, classify_exception as classify_profile_exception
from silver.profile_report import container_identity, load_container_evidence, publish, read_ref

STAGE = 'PARSE_DOCUMENTS'
STAGE_LABEL = 'parse-documents'
REQUEST_STAGE = 'P3-05_PARSE_DOCUMENTS'
JOB_PATH = '/opt/spark/jobs/parse_documents.py'
CONTAINER_PREFIX = 'rag-silver-parse-documents-'
MANIFEST_DIR = '/opt/rag-office/manifests'
SHARD_COUNT = 16
DATASETS = ('build_documents', 'parse_artifacts')
CODE_PATHS = {
    'parse_job': 'silver/jobs/parse.py',
    'parse_io': 'silver/parse_report.py',
    'parse_entrypoint': 'orchestration/jobs/parse_documents.py',
    **{f'parser_{name}': f'silver/parser/{name}.py'
       for name in ('html_blocks', 'legal_structure', 'legal_tables', 'spans', 'artifacts')},
}
UNKNOWN_ERROR = f'{STAGE}_UNKNOWN_ERROR'
TEMPORARY_IO_ERROR = f'{STAGE}_TEMPORARY_IO_ERROR'
_RETRYABLE = {TEMPORARY_IO_ERROR, *(code.replace('PROFILE_', STAGE + '_', 1) for code in RETRYABLE_CODES)}


class ParseFailure(RuntimeError):
    def __init__(self, reason: str):
        self.error_code = f'{STAGE}_{reason}'
        super().__init__(self.error_code)


def classify_failure(code: str) -> dict:
    return {'error_code': code, 'retryable': code in _RETRYABLE}


def classify_exception(error: Exception) -> dict:
    if isinstance(error, ParseFailure):
        return classify_failure(error.error_code)
    if isinstance(error, NormalizeFailure):
        return classify_failure(f"{STAGE}_{error.error_code.removeprefix('NORMALIZE_METADATA_')}")
    code = classify_profile_exception(error)['error_code']
    return classify_failure(code.replace('PROFILE_', STAGE + '_', 1) if code in RETRYABLE_CODES else UNKNOWN_ERROR)


def validate_mode(conf: dict) -> None:
    if 'parse_mode' not in conf and 'sample_id' not in conf:
        return  # Bootstrap P2-04 before a sample exists.
    if conf.get('parse_mode') == 'full' and 'sample_id' not in conf:
        return
    sample_id = conf.get('sample_id')
    if (conf.get('parse_mode') != 'sample' or not isinstance(sample_id, str)
            or not re.fullmatch(r'sample-[a-f0-9]{20}', sample_id)):
        raise ValueError('Use parse_mode=full alone or parse_mode=sample with a P2-08 sample_id')


def read_sample(sample_id: str, snapshot: str, namespace: str) -> tuple[dict, list[dict]]:
    base = Path(os.getenv('RAG_MANIFEST_DIR', MANIFEST_DIR))
    folder = base / sample_id
    raw = (folder / 'manifest.json').read_bytes()
    report = json.loads((folder / 'selection-report.json').read_bytes())
    digest = hashlib.sha256(raw).hexdigest()
    manifest = json.loads(raw)
    if (not matching(manifest, {'sample_id': sample_id, 'snapshot_id': snapshot, 'source_repo_id': namespace})
            or not matching(report, {'sample_id': sample_id, 'manifest_sha256': digest})):
        raise ParseFailure('SAMPLE_SOURCE_MISMATCH')
    rows = manifest['documents']
    if (not isinstance(rows, list) or not rows or len(rows) != report['selected_count']
            or any(not isinstance(row['id'], str) or not row['id'].strip()
                   or row['split'] not in ('dev', 'holdout') for row in rows)
            or len({row['id'] for row in rows}) != len(rows)):
        raise ParseFailure('INVALID_SAMPLE_IDS')
    members = [{key: row[key] for key in ('id', 'split', 'group_id')} for row in rows]
    selection = hashlib.sha256(canonical_bytes([snapshot, members])).hexdigest()
    if selection != manifest['selection_sha256'] or selection != report['selection_sha256']:
        raise ParseFailure('SAMPLE_SELECTION_MISMATCH')
    return {'sample_id': sample_id, 'manifest_sha256': digest, 'selection_sha256': selection,
            'selected_count': len(rows)}, rows


def settings(conf: dict, snapshot: str, namespace: str) -> dict:
    validate_mode(conf)
    config = {'stage': REQUEST_STAGE, 'namespace': namespace, 'parser_spec': make_parser_spec(),
              'parse_mode': conf['parse_mode'], 'shard_count': SHARD_COUNT}
    if config['parse_mode'] == 'sample':
        config['sample'], _ = read_sample(conf['sample_id'], snapshot, namespace)
    return config


def output_root(silver_build_id: str, execution_id: str) -> str:
    return f'silver-{STAGE_LABEL}/{silver_build_id}/{execution_id}'


def _data_root(request: dict) -> str:
    return (f"s3://{request['silver_bucket']}/builds/{request['silver_build_id']}/"
            f"executions/{request['execution_id']}/")


def load_inputs(store: Storage, request: dict) -> dict:
    reconcile = reconcile_report.read_checkpoint(
        store, request, 'reconcile', f'silver-{reconcile_report.STAGE_LABEL}', reconcile_report.STAGE,
    )
    documents = reconcile['outputs']['documents']
    attempt = request['upstream']['reconcile']['stage_attempt_id']
    check_dataset(documents, f'{_data_root(request)}{reconcile_report.STAGE_LABEL}/{attempt}/documents/')
    return {'documents': documents}


def load_request(store: Storage, ref: str) -> tuple[dict, str]:
    raw = read_ref(store, ref)
    request = json.loads(raw)
    if not matching(request, {'record_version': 1, 'stage': REQUEST_STAGE}):
        raise ValueError('Invalid parse request')
    config = request['config']
    scope = {'parse_mode': config['parse_mode']}
    if 'sample' in config:
        scope['sample_id'] = config['sample']['sample_id']
    validate_mode(scope)
    if (not matching(config, {'stage': REQUEST_STAGE, 'shard_count': SHARD_COUNT, 'parser_spec': make_parser_spec()})
            or type(request['attempt_no']) is not int or request['attempt_no'] < 1
            or set(request['upstream']) != {'reconcile'}):
        raise ValueError('Invalid parser or attempt configuration')
    upstream = request['upstream']['reconcile']
    for ident in (request['execution_id'], request['stage_attempt_id'], upstream['stage_attempt_id']):
        if str(UUID(ident)) != ident:
            raise ValueError('Invalid parse UUID')
    for digest in (request['silver_build_id'], request['build_request_sha256'], request['input_fingerprint'],
                   upstream['checkpoint_sha256'], upstream['request_sha256']):
        if not re.fullmatch(r'[0-9a-f]{64}', digest):
            raise ValueError('Invalid parse input hash')
    root = output_root(request['silver_build_id'], request['execution_id'])
    key = f"{root}/{request['stage_attempt_id']}"
    if (request['output_key'] != key or ref != store.uri(key + '/request.json')
            or request['silver_bucket'] == store.bucket
            or not re.fullmatch(r'[a-z0-9][a-z0-9.-]+', request['silver_bucket'])
            or request['data_output_prefix'] != f"{_data_root(request)}{STAGE_LABEL}/{request['stage_attempt_id']}/"):
        raise ValueError('Unexpected parse request or output location')
    return request, hashlib.sha256(raw).hexdigest()


def report_identity(request: dict, digest: str) -> dict:
    fields = (*BUILD_FIELDS, 'build_request_ref', 'build_request_sha256', 'stage_attempt_id', 'attempt_no', 'upstream')
    return {**{key: request[key] for key in fields}, 'stage': STAGE, 'request_sha256': digest}


def load_container_result(store: Storage, pointer: dict, outcome: dict) -> tuple[dict, str, dict, dict, bytes]:
    ref = pointer['parse_request_ref']
    request, digest = load_request(store, ref)
    fields = {key: pointer[key] for key in ('silver_build_id', 'execution_id', 'stage_attempt_id', 'spark_image')}
    if digest != pointer['parse_request_sha256'] or not matching(request, fields):
        raise ValueError('Parse request differs from the prepared attempt')
    identity = container_identity(request, ref, digest, job_path=JOB_PATH, prefix=CONTAINER_PREFIX)
    result, raw = load_container_evidence(store, request['output_key'], identity, outcome)
    return request, digest, identity, result, raw


def verify_counts(report: dict, expected: int) -> None:
    counts = report['counts']
    errors = report['error_counts']
    if (set(counts) != {'selected', 'parsed', 'skipped', 'failed'}
            or any(type(n) is not int or n < 0 for n in counts.values())
            or counts['selected'] != expected
            or counts['parsed'] + counts['skipped'] + counts['failed'] != expected
            or any(not k or type(n) is not int or n < 1 for k, n in errors.items())
            or sum(errors.values()) != expected - counts['parsed']
            or report['outputs']['build_documents']['row_count'] != expected
            or report['outputs']['parse_artifacts']['row_count'] != counts['parsed']):
        raise ValueError('Inconsistent parse counts')


def publish_completion(store: Storage, pointer: dict, outcome: dict) -> dict[str, str]:
    request, digest, _, result, result_raw = load_container_result(store, pointer, outcome)
    if result['container_state'] != 'exited' or result['exit_code'] != 0:
        raise ValueError('Parse container did not exit successfully')
    root = request['output_key']
    report_raw = store.read_bytes(root + '/report.json')
    report = json.loads(report_raw)
    config = request['config']
    identity = {**report_identity(request, digest), 'config': config, 'status': 'SUCCEEDED'}
    if not matching(report, identity) or set(report['outputs']) != set(DATASETS):
        raise ValueError('Parse report differs from its request')
    verify_counts(report, config['sample']['selected_count'] if config['parse_mode'] == 'sample'
                  else request['inputs']['documents']['row_count'])
    output = Storage(store.client, bucket=request['silver_bucket'])
    for name, dataset in report['outputs'].items():
        check_dataset(dataset, request['data_output_prefix'] + name + '/',
                      shard_count=SHARD_COUNT if dataset['row_count'] else None)
        verify_dataset_bytes(output, dataset)
    return publish(store, root + '/completion.json', {
        'record_version': 1, **identity, 'request_ref': pointer['parse_request_ref'],
        'container_id': result['container_id'], 'exit_code': 0,
        'container_result_ref': store.uri(root + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(result_raw).hexdigest(),
        'report_ref': store.uri(root + '/report.json'), 'report_sha256': hashlib.sha256(report_raw).hexdigest(),
        'outputs': report['outputs'], 'counts': report['counts'],
    })


def load_completion(store: Storage, request: dict, digest: str, ref: str, sha256: str) -> None:
    if ref != store.uri(request['output_key'] + '/completion.json'):
        raise ValueError('Unexpected parse checkpoint location')
    raw = read_ref(store, ref)
    expected = {**report_identity(request, digest), 'record_version': 1, 'status': 'SUCCEEDED',
                'config': request['config']}
    if hashlib.sha256(raw).hexdigest() != sha256 or not matching(json.loads(raw), expected):
        raise ValueError('Parse checkpoint differs from the catalog')
