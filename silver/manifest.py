"""Publish the outputs already recorded by Silver stages, without rescanning Parquet."""

import hashlib
import json

from bronze.storage import Storage
from silver.profile_report import read_ref

IDENTITY = ('silver_build_id', 'snapshot_id', 'transform_spec_hash', 'input_fingerprint')
STAGES = ('profile', 'lineage', 'normalize', 'reconcile', 'relationships', 'parse')
BASE_OUTPUTS = ('lineage', 'normalized_metadata', 'documents', 'source_dispositions',
                'document_quarantine', 'relationships', 'relationship_quarantine')


def manifest_key(build_id: str, execution_id: str) -> str:
    return f'builds/{build_id}/executions/{execution_id}/silver-manifest.json'


def verify_manifest(store: Storage, build: dict, ref: str, sha256: str) -> bool:
    """The catalog retains the producing execution even when a new run reuses it."""
    producer = str(build['current_execution_id'])
    key = manifest_key(build['silver_build_id'], producer)
    if ref != store.uri(key):
        return False
    raw = store.read_bytes(key)
    if hashlib.sha256(raw).hexdigest() != sha256:
        return False
    document = json.loads(raw)
    if (not isinstance(document, dict) or document.get('record_version') != 1
            or document.get('execution_id') != producer
            or any(document.get(k) != build[k] for k in IDENTITY)):
        return False
    mode = document['selection']['parse_mode']
    datasets = set(BASE_OUTPUTS)
    if mode in ('sample', 'full'):
        datasets.update(('build_documents', 'parse_artifacts'))
    elif mode != 'disabled':
        return False
    return set(document['outputs']) == datasets


#Chứa cả attempt_id của lần chạy thành công
def _assemble(ops: Storage, build: dict, checkpoints: dict) -> dict:
    # Only copy the evidence already produced by the selected attempts.
    stages = {}
    data = {}
    for name, link in checkpoints.items():
        checkpoint = json.loads(read_ref(ops, link['ref']))
        stages[name] = {**link, 'stage_attempt_id': checkpoint['stage_attempt_id']}
        if name != 'profile':
            stages[name].update(report_ref=checkpoint['report_ref'], report_sha256=checkpoint['report_sha256'])
            data[name] = checkpoint['outputs']
        if name == 'parse':
            stages[name]['counts'] = checkpoint['counts']

    outputs = {
        'lineage': data['lineage'],
        'normalized_metadata': data['normalize']['metadata']['rows'],
        'documents': data['reconcile']['documents'],
        'source_dispositions': data['reconcile']['source_dispositions'],
        'document_quarantine': data['reconcile']['quarantine'],
        'relationships': data['relationships']['relationships'],
        'relationship_quarantine': data['relationships']['quarantine'],
        **data['parse']
    }
    config = build['config'].get('parse_documents', {})
    return {
        'record_version': 1,
        **{k: build[k] for k in (*IDENTITY, 'execution_id', 'bronze_run_id', 'inputs',
                                 'config', 'dependencies', 'code', 'spark_image', 'spark_version')},
        'selection': {'parse_mode': config.get('parse_mode', 'disabled'), 'sample': config.get('sample')},
        'parser': config.get('parser_spec'),
        'parser_regression_status': 'NOT_EVALUATED' if config else 'NOT_APPLICABLE',
        'stages': stages, 'outputs': outputs,
    }


def publish_manifest(ops: Storage, silver: Storage, build: dict, pointer: dict) -> dict[str, str]:
    """Recover an existing publication even if the database commit reply was lost."""
    key = manifest_key(build['silver_build_id'], build['execution_id'])
    checkpoints = {
        name: {'ref': pointer[f'{name}_completion_ref'], 'sha256': pointer[f'{name}_completion_sha256']}
        for name in STAGES
    }
    source = {k: pointer[k] for k in ('build_request_ref', 'build_request_sha256')}
    raw = silver.read_optional(key)
    if raw is None:
        document = {**source, **_assemble(ops, build, checkpoints)}
        silver.create_json(key, document)
        raw = silver.read_bytes(key)
        if json.loads(raw) != document:
            raise ValueError('A different Silver manifest won publication')
    else:
        saved = json.loads(raw)
        if (any(saved.get(k) != v for k, v in source.items())
                or set(saved['stages']) != set(checkpoints)
                or any(saved['stages'][name][k] != v
                       for name, link in checkpoints.items() for k, v in link.items())):
            raise ValueError('Existing Silver manifest belongs to different inputs')
    return {'ref': silver.uri(key), 'sha256': hashlib.sha256(raw).hexdigest()}
