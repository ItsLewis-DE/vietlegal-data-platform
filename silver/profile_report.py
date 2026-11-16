"""Shared profile artifact IO/verification; no PySpark or database dependency."""
import hashlib
import json
import os
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from bronze.storage import Storage

CONFIGS = {'metadata', 'content', 'relationships'}


def ops_store():
    client = boto3.client('s3', endpoint_url=os.environ['MINIO_ENDPOINT'],
                          aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
                          aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],
                          region_name=os.getenv('AWS_DEFAULT_REGION', 'us-east-1'),
                          config=Config(signature_version='s3v4', s3={'addressing_style': 'path'},
                                        connect_timeout=10, read_timeout=60,
                                        retries={'mode': 'standard', 'max_attempts': 3}))
    return Storage(client, bucket=os.environ.get('MINIO_OPS_BUCKET', 'ops'))


def read_ref(store, ref):
    parts = urlsplit(ref)
    if (parts.scheme != 's3' or parts.netloc != store.bucket or parts.username
            or parts.query or parts.fragment or not parts.path.removeprefix('/')):
        raise ValueError('Unexpected profile object reference')
    return store.read_bytes(parts.path.removeprefix('/'))


def publish(store, key, document):
    store.create_json(key, document)
    raw = store.read_bytes(key)
    if json.loads(raw) != document:
        raise ValueError('Profile artifact already exists with different contents')
    return {'ref': store.uri(key), 'sha256': hashlib.sha256(raw).hexdigest()}


def load_request(store, ref):
    raw = read_ref(store, ref)
    request = json.loads(raw)
    if request.get('stage') != 'P2-01_SOURCE_PROFILE' or set(request.get('inputs', {})) != CONFIGS:
        raise ValueError('Invalid source profile request')
    from uuid import UUID
    if str(UUID(request['execution_id'])) != request['execution_id']:
        raise ValueError('Noncanonical execution UUID')
    expected_prefix = f"silver-profile/{request['silver_build_id']}/{request['execution_id']}"
    if request['output_key'] != expected_prefix:
        raise ValueError('Unexpected profile output prefix')
    for files in request['inputs'].values():
        if not isinstance(files, list) or not files:
            raise ValueError('Profile input files are missing')
        for item in files:
            uri = urlsplit(item['ref'])
            if (uri.scheme != 's3' or uri.netloc != request['bronze_bucket'] or uri.query
                    or uri.fragment or uri.username or not uri.path.removeprefix('/')):
                raise ValueError('Unexpected source object reference')
    return request, hashlib.sha256(raw).hexdigest()


def verify_summary(store, request, request_sha256):
    summary_ref = store.uri(request['output_key'] + '/summary.json')
    raw = read_ref(store, summary_ref)
    summary = json.loads(raw)
    identity = {'silver_build_id': request['silver_build_id'], 'execution_id': request['execution_id'],
                'input_fingerprint': request['input_fingerprint'], 'request_sha256': request_sha256}
    if (summary.get('stage') != 'SOURCE_PROFILE' or summary.get('status') != 'SUCCEEDED'
            or any(summary.get(k) != v for k, v in identity.items())
            or set(summary.get('reports', {})) != CONFIGS):
        raise ValueError('Profile summary identity/status/membership mismatch')
    for name, artifact in summary['reports'].items():
        expected_ref = store.uri(request['output_key'] + f'/{name}.json')
        if artifact['ref'] != expected_ref:
            raise ValueError('Report does not belong to this attempt')
        report_raw = read_ref(store, artifact['ref'])
        if hashlib.sha256(report_raw).hexdigest() != artifact['sha256']:
            raise ValueError('Profile report hash mismatch')
        report = json.loads(report_raw)
        if (any(report.get(k) != v for k, v in identity.items()) or report.get('config') != name
                or report.get('status') != 'SUCCEEDED' or report.get('full_value_scan') is not True
                or report.get('input_files') != request['inputs'][name]
                or report.get('blocking_errors') != []
                or type(report.get('row_count')) is not int or report['row_count'] < 0
                or not isinstance(report.get('columns'), dict) or not report['columns']
                or not isinstance(report.get('schema'), dict) or not isinstance(report.get('keys'), dict)):
            raise ValueError('Profile report is incomplete or blocking')
        fields = {field['name']: field['type'] for field in report['schema']['fields']}
        if (set(fields) != set(report['columns'])
                or not set(request['config']['required_string_columns'][name]) <= set(fields)
                or report['keys']['columns'] != request['config']['key_columns'][name]):
            raise ValueError('Profile schema/key metrics are incomplete')
        counts = [item.get('source_reported_num_rows') for item in request['inputs'][name]]
        expected = sum(counts) if all(type(n) is int and n >= 0 for n in counts) else None
        matches = None if expected is None else expected == report['row_count']
        if report['count_check'] != {'expected': expected, 'actual': report['row_count'], 'matches': matches}:
            raise ValueError('Profile count check does not match input metadata')
        if request['config']['count_mismatch_blocks'] and matches is False:
            raise ValueError('Profile row count mismatch')
        for key in ('duplicate_groups', 'rows_in_duplicate_groups', 'extra_rows', 'missing_key_rows'):
            if type(report['keys'][key]) is not int or not 0 <= report['keys'][key] <= report['row_count']:
                raise ValueError('Invalid profile key counts')
        for column_name, column in report['columns'].items():
            if type(column.get('null_count')) is not int or not 0 <= column['null_count'] <= report['row_count']:
                raise ValueError('Invalid profile column counts')
            if fields[column_name] == 'string':
                for key in ('empty_string_count', 'whitespace_only_count', 'invalid_utf8_count'):
                    if type(column.get(key)) is not int or not 0 <= column[key] <= report['row_count']:
                        raise ValueError('Invalid profile string counts')
                if column['invalid_utf8_count'] != 0 or not all(
                    isinstance(column.get(key), dict) for key in ('length_chars', 'length_bytes')
                ):
                    raise ValueError('Invalid or incomplete string scan')
    return {'summary_ref': summary_ref, 'summary_sha256': hashlib.sha256(raw).hexdigest(),
            'profile_status': 'SUCCEEDED'}
