from collections.abc import Callable, Mapping
import hashlib
import json
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

from silver.builds import BuildCatalog, ExecutionInput
from silver.identity import make_build_spec


#Kiểm tra đường dẫn minio
def _s3_parts(ref: str):
    if not isinstance(ref, str):
        raise ValueError('Evidence reference must be an s3:// URI')
    parts = urlsplit(ref)
    if (parts.scheme != 's3' or not parts.netloc or not parts.path.startswith('/')
            or parts.path == '/' or parts.query or parts.fragment or parts.username):
        raise ValueError('Evidence reference must be an explicit s3://bucket/key URI')
    return parts


def lookup_build(
    *, download_result: Mapping, source_plan: Mapping,
    source_files: Mapping[str, str | Path], config: Mapping,
    dependencies: Mapping[str, str],
    execution_id: str, catalog: BuildCatalog, read_bytes: Callable[[str], bytes],
    verify_manifest: Callable[[dict, str, str], bool] | None = None,
    airflow_dag_run_id: str | None = None, output_prefix: str | None = None,
    max_attempts: int = 3,
) -> dict:
    
    spec = make_build_spec(
        download_result=download_result, source_plan=source_plan,
        source_files=source_files, config=config, dependencies=dependencies,
    ) #Tạo spec input
    execution_id = str(UUID(execution_id))
    plan_ref = download_result['plan_ref']
    plan_parts = _s3_parts(plan_ref)
    if not plan_parts.path.endswith('/ingestion-plan.json'):
        raise ValueError('plan_ref must point to ingestion-plan.json')
    run_path = plan_parts.path.removesuffix('/ingestion-plan.json')
    file_checks_ref = urlunsplit(plan_parts._replace(path=run_path + '/evidence/file-checks.json'))
    report_ref = download_result['report_ref']
    report_parts = _s3_parts(report_ref)
    if (report_parts.netloc != plan_parts.netloc
            or not report_parts.path.startswith(run_path + '/evidence/checks/')
            or not report_parts.path.endswith('.json')):
        raise ValueError('report_ref must belong to this Bronze run')

    digests = {}
    for name, ref in (('file_checks', file_checks_ref), ('verification_report', report_ref)):
        raw = read_bytes(ref)
        if not isinstance(raw, bytes):
            raise ValueError('read_bytes must return stored bytes')
        evidence = json.loads(raw)
        if not isinstance(evidence, dict) or evidence.get('status') != 'VERIFIED':
            raise ValueError(f'{name} must be a VERIFIED JSON report')
        for key in ('run_id', 'source_revision', 'plan_sha256', 'source_lock_sha256'):
            if evidence.get(key) != download_result.get(key):
                raise ValueError(f'{name} does not belong to the supplied download: {key}')
        if name == 'verification_report' and evidence != {
            key: value for key, value in download_result.items() if key != 'report_ref'
        }:
            raise ValueError('verification report differs from the supplied download result')
        digests[name] = hashlib.sha256(raw).hexdigest()

    execution = ExecutionInput(
        execution_id=execution_id, bronze_run_id=download_result['run_id'],
        file_checks_ref=file_checks_ref, file_checks_sha256=digests['file_checks'],
        plan_ref=plan_ref, plan_sha256=download_result['plan_sha256'],
        source_lock_sha256=download_result['source_lock_sha256'],
        verification_report_ref=report_ref,
        verification_report_sha256=digests['verification_report'],
        airflow_dag_run_id=airflow_dag_run_id,
        output_prefix=output_prefix or f's3://silver/builds/{spec.silver_build_id}/attempts/{execution_id}/',
    )
    return catalog.start(
        spec, execution, verify_manifest=verify_manifest, max_attempts=max_attempts,
    )
