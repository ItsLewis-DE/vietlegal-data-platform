"""Shared profile artifact IO/verification; no PySpark or database dependency."""
import hashlib
import json
import os
import re
from urllib.parse import urlsplit
from uuid import UUID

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
    if (not isinstance(request, dict) or request.get('stage') != 'P2-01_SOURCE_PROFILE'
            or not isinstance(request.get('inputs'), dict) or set(request['inputs']) != CONFIGS):
        raise ValueError('Invalid source profile request')
    if str(UUID(request['execution_id'])) != request['execution_id']:
        raise ValueError('Noncanonical execution UUID')
    expected_prefix = f"silver-profile/{request['silver_build_id']}/{request['execution_id']}/{request['stage_attempt_id']}"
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
