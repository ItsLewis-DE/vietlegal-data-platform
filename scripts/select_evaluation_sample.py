"""Build a versioned evaluation sample from a verified P2-04 checkpoint."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit
from uuid import UUID

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
import pyarrow.parquet as pq
import yaml

from bronze.storage import Storage
from evaluation.sampling import COLUMNS, VERSION, digest, inspect_document, read_settings, select_sample
from silver.identity import snapshot_id
from silver.normalize_report import check_dataset, matching
from silver.profile_report import read_ref
from silver.reconcile_report import STAGE, STAGE_LABEL, output_root

ROOT = Path(__file__).resolve().parents[1]


def _read_verified_json(store: Storage, ref: str, expected: str) -> dict:
    raw = read_ref(store, ref)
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError(f'SHA-256 không khớp với {ref}')
    document = json.loads(raw)
    if not isinstance(document, dict):
        raise ValueError(f'JSON không đúng cấu trúc ở {ref}')
    return document


def load_source(ops: Storage, silver: Storage, bronze: Storage, ref: str, sha256: str) -> tuple[dict, dict]:
    checkpoint = _read_verified_json(ops, ref, sha256)
    if not matching(checkpoint, {'record_version': 1, 'stage': STAGE, 'status': 'SUCCEEDED'}):
        raise ValueError('Cần checkpoint P2-04 đã SUCCEEDED')
    build_id = checkpoint['silver_build_id']
    execution_id = checkpoint['execution_id']
    attempt_id = checkpoint['stage_attempt_id']
    if (not re.fullmatch(r'[0-9a-f]{64}', build_id) or str(UUID(execution_id)) != execution_id
            or str(UUID(attempt_id)) != attempt_id):
        raise ValueError('Build ID, execution ID hoặc attempt ID không hợp lệ')
    if ref != ops.uri(f'{output_root(build_id, execution_id)}/{attempt_id}/completion.json'):
        raise ValueError('URI checkpoint P2-04 không khớp với build và attempt')

    build = _read_verified_json(ops, checkpoint['build_request_ref'], checkpoint['build_request_sha256'])
    if not matching(build, {
        'kind': 'SILVER_BUILD', 'silver_bucket': silver.bucket, 'bronze_bucket': bronze.bucket,
        **{name: checkpoint[name] for name in ('silver_build_id', 'execution_id', 'snapshot_id', 'input_fingerprint')},
    }):
        raise ValueError('Build request không khớp checkpoint P2-04')
    plan = _read_verified_json(bronze, build['plan_ref'], build['plan_sha256'])
    if not plan.get('source_revision') or snapshot_id(plan) != checkpoint['snapshot_id']:
        raise ValueError('Bronze plan không khớp snapshot của checkpoint P2-04')

    dataset = checkpoint['outputs']['documents']
    check_dataset(dataset, f's3://{silver.bucket}/builds/{build_id}/executions/{execution_id}/'
                           f'{STAGE_LABEL}/{attempt_id}/documents/')
    source = {
        **{name: checkpoint[name] for name in ('silver_build_id', 'execution_id', 'snapshot_id', 'input_fingerprint')},
        'source_revision': plan['source_revision'], 'source_repo_id': plan['repo_id'],
        'reconcile_completion_ref': ref, 'reconcile_completion_sha256': sha256,
    }
    return source, dataset


def _candidates(store: Storage, dataset: dict):
    count = 0
    for file in dataset['files']:
        key = urlsplit(file['ref']).path.removeprefix('/')
        with NamedTemporaryFile(prefix='rag-evaluation-', suffix='.parquet') as scratch:
            hasher = hashlib.sha256()
            for chunk in store.iter_bytes(key):
                hasher.update(chunk)
                scratch.write(chunk)
            if scratch.tell() != file['size_bytes'] or hasher.hexdigest() != file['sha256']:
                raise ValueError(f'Parquet không khớp kích thước hoặc SHA-256 ở {file["ref"]}')
            scratch.flush()
            with pq.ParquetFile(scratch.name) as parquet:
                if set(COLUMNS) - set(parquet.schema_arrow.names):
                    raise ValueError(f'Parquet thiếu cột để chọn mẫu ở {file["ref"]}')
                for batch in parquet.iter_batches(batch_size=128, columns=list(COLUMNS)):
                    count += batch.num_rows
                    for row in batch.to_pylist():
                        yield inspect_document(row)
    if count != dataset['row_count']:
        raise ValueError('Số dòng trong Parquet không khớp checkpoint P2-04')


def load_profile_baseline(ops: Storage, source: dict, ref: str, sha256: str) -> dict:
    report = _read_verified_json(ops, ref, sha256)
    if not matching(report, {
        'stage': 'SOURCE_PROFILE', 'status': 'SUCCEEDED', 'config': 'content',
        **{name: source[name] for name in ('silver_build_id', 'execution_id', 'input_fingerprint')},
    }):
        raise ValueError('Report content của P2-01 không khớp lần chạy P2-04')
    return {'ref': ref, 'sha256': sha256, 'row_count': report['row_count'],
            'html_length_chars': report['columns']['content_html']['length_chars']}


def _create_once(path: Path, raw: bytes, *, keep_existing: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent) as scratch:
        scratch.write(raw)
        scratch.flush()
        # The scheduler and Spark read manifests under different container UIDs.
        if not keep_existing:
            os.fchmod(scratch.fileno(), 0o644)
        try:
            os.link(scratch.name, path)
        except FileExistsError:
            if not keep_existing and path.read_bytes() != raw:
                raise ValueError(f'File đã tồn tại với nội dung khác tại {path}')


def _json_bytes(document: dict) -> bytes:
    return (json.dumps(document, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False) + '\n').encode('utf-8')


def write_sample(output: Path, source: dict, documents: list[dict], report: dict, settings: dict) -> Path:
    selection_hash = digest([source['snapshot_id'], [
        {key: row[key] for key in ('id', 'split', 'group_id')} for row in documents
    ]])
    sample_id = 'sample-' + digest([VERSION, source, settings, selection_hash, report.get('profile_baseline')])[:20]
    manifest_dir = output / 'manifests' / sample_id
    labels_dir = output / 'labels' / sample_id
    manifest = _json_bytes({
        'sample_id': sample_id, 'selection_version': VERSION, **source,
        'settings': settings, 'selection_sha256': selection_hash, 'documents': documents,
    })
    _create_once(manifest_dir / 'manifest.json', manifest)
    _create_once(manifest_dir / 'selection-report.json', _json_bytes({
        'sample_id': sample_id, **report, 'selection_sha256': selection_hash,
        'manifest_sha256': hashlib.sha256(manifest).hexdigest(),
    }))
    for name in ('structure.jsonl', 'retrieval.jsonl'):
        _create_once(labels_dir / name, b'', keep_existing=True)
    return manifest_dir


def _stores(endpoint: str | None) -> tuple[Storage, Storage, Storage]:
    load_dotenv(ROOT / '.env')
    access_key = os.getenv('MINIO_SILVER_ACCESS_KEY') or os.getenv('MINIO_SILVER_USER', 'rag-silver')
    secret_key = os.getenv('MINIO_SILVER_SECRET_KEY') or os.getenv('MINIO_SILVER_PASSWORD')
    if not secret_key:
        raise ValueError('Thiếu MINIO_SILVER_SECRET_KEY hoặc MINIO_SILVER_PASSWORD')
    endpoint = endpoint or os.getenv('MINIO_ENDPOINT') or f"http://127.0.0.1:{os.getenv('MINIO_API_PORT', '9000')}"
    client = boto3.client(
        's3', endpoint_url=endpoint, aws_access_key_id=access_key, aws_secret_access_key=secret_key,
        region_name=os.getenv('MINIO_REGION', 'us-east-1'),
        config=Config(signature_version='s3v4', s3={'addressing_style': 'path'}, connect_timeout=5),
    )
    return (Storage(client, bucket=os.getenv('MINIO_OPS_BUCKET', 'ops')),
            Storage(client, bucket=os.getenv('MINIO_SILVER_BUCKET', 'silver')),
            Storage(client, bucket=os.getenv('MINIO_BUCKET', 'bronze')))


def main() -> None:
    parser = argparse.ArgumentParser(description='Chọn bộ mẫu đánh giá từ checkpoint P2-04')
    parser.add_argument('--checkpoint-ref', required=True, help='URI s3:// của completion.json P2-04')
    parser.add_argument('--checkpoint-sha256', required=True, help='SHA-256 checkpoint do P2-04 trả về')
    parser.add_argument('--profile-report-ref', help='URI content.json từ P2-01 để tham khảo độ dài HTML')
    parser.add_argument('--profile-report-sha256', help='SHA-256 của report content.json')
    parser.add_argument('--config', type=Path, default=ROOT / 'configs/evaluation-sample.yaml')
    parser.add_argument('--output', type=Path, default=ROOT / 'evaluation')
    parser.add_argument('--endpoint', help='Địa chỉ MinIO khi cần ghi đè MINIO_ENDPOINT')
    args = parser.parse_args()
    try:
        if not re.fullmatch(r'[0-9a-f]{64}', args.checkpoint_sha256):
            raise ValueError('--checkpoint-sha256 phải là SHA-256 hex viết thường')
        profile_ref, profile_hash = args.profile_report_ref, args.profile_report_sha256
        if (bool(profile_ref) != bool(profile_hash)
                or profile_hash and not re.fullmatch(r'[0-9a-f]{64}', profile_hash)):
            raise ValueError('Report P2-01 cần cả URI và SHA-256 hex viết thường')
        settings = read_settings(yaml.safe_load(args.config.read_text(encoding='utf-8'))) #Tải file config
        ops, silver, bronze = _stores(args.endpoint)
        source, dataset = load_source(ops, silver, bronze, args.checkpoint_ref, args.checkpoint_sha256) #Kiểm tra checkpoint
        baseline = load_profile_baseline(ops, source, profile_ref, profile_hash) if profile_ref else None #Dựa vào profile ghi ra các trường thông tin cơ bản
        documents, report = select_sample(_candidates(silver, dataset), settings)
        if baseline is not None:
            report['profile_baseline'] = baseline
        directory = write_sample(args.output, source, documents, report, settings)
    except (ValueError, KeyError, TypeError, OSError, BotoCoreError, ClientError, yaml.YAMLError) as error:
        parser.exit(1, f'Không thể tạo bộ mẫu P2-08 — {error}\n')
    print(directory)


if __name__ == '__main__':
    main()
