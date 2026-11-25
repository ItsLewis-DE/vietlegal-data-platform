"""Shared profile artifact IO/verification; no PySpark or database dependency."""
import hashlib
import json
import os
from urllib.parse import urlsplit
from uuid import UUID

import boto3
from botocore.config import Config
from bronze.storage import Storage

CONFIGS = {'metadata', 'content', 'relationships'}


def ops_store() -> Storage:
    client = boto3.client('s3', endpoint_url=os.environ['MINIO_ENDPOINT'],
                          aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
                          aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],
                          region_name=os.getenv('AWS_DEFAULT_REGION', 'us-east-1'),
                          config=Config(signature_version='s3v4', s3={'addressing_style': 'path'},
                                        connect_timeout=10, read_timeout=60,
                                        retries={'mode': 'standard', 'max_attempts': 3}))
    return Storage(client, bucket=os.environ.get('MINIO_OPS_BUCKET', 'ops'))


def read_ref(store: Storage, ref: str) -> bytes:
    parts = urlsplit(ref)
    if (parts.scheme != 's3' or parts.netloc != store.bucket or parts.username
            or parts.query or parts.fragment or not parts.path.removeprefix('/')):
        raise ValueError('Unexpected profile object reference')
    return store.read_bytes(parts.path.removeprefix('/'))


def publish(store: Storage, key: str, document: dict) -> dict[str, str]:
    store.create_json(key, document)
    raw = store.read_bytes(key)
    if json.loads(raw) != document:
        raise ValueError('Profile artifact already exists with different contents')
    return {'ref': store.uri(key), 'sha256': hashlib.sha256(raw).hexdigest()}


def load_request(store: Storage, ref: str) -> tuple[dict, str]:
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

#Kiểm tra có đúng container của attempt đó k
def load_container_result(
    store: Storage, pointer: dict, outcome: dict | None = None,
) -> tuple[dict, str, dict, dict, bytes]:
    """Read matching terminal Docker evidence without contacting Docker or Spark."""
    request_ref = pointer['profile_request_ref']
    request, digest = load_request(store, request_ref)
    if digest != pointer['profile_request_sha256']:
        raise ValueError('Profile request hash differs from the prepared attempt')
    for field in ('execution_id', 'silver_build_id', 'stage_attempt_id', 'spark_image'):
        if request[field] != pointer[field]:
            raise ValueError(f'Profile request does not match the prepared {field}')
    identity = container_identity(request, request_ref, digest,
                                  job_path='/opt/spark/jobs/source_profile.py', prefix='rag-silver-')
    saved, raw = load_container_evidence(store, request['output_key'], identity, outcome)
    return request, digest, identity, saved, raw


def container_identity(request: dict, request_ref: str, digest: str, *,
                       job_path: str, prefix: str) -> dict:
    return {
        'record_version': 1, 'silver_build_id': request['silver_build_id'],
        'execution_id': request['execution_id'], 'stage_attempt_id': request['stage_attempt_id'],
        'request_ref': request_ref, 'request_sha256': digest,
        'container_name': prefix + request['stage_attempt_id'],
        'image': request['spark_image'],
        'command': [job_path, '--request-ref', request_ref,
                    '--execution-id', request['execution_id'],
                    '--stage-attempt-id', request['stage_attempt_id']],
    }


def load_container_evidence(store: Storage, root: str, identity: dict,
                            outcome: dict | None = None) -> tuple[dict, bytes]:
    receipt = json.loads(store.read_bytes(root + '/container.json'))
    raw = store.read_bytes(root + '/container-result.json')
    saved = json.loads(raw)
    for document in (receipt, saved):
        if (not isinstance(document, dict)
                or any(document.get(key) != value for key, value in identity.items())
                or not isinstance(document.get('container_id'), str) or not document['container_id']):
            raise ValueError('Docker evidence does not match the profile attempt')
    if ((outcome is not None and saved != outcome)
            or saved['container_id'] != receipt['container_id']
            or saved.get('container_state') not in {'exited', 'dead'}
            or type(saved.get('exit_code')) is not int):
        raise ValueError('No matching terminal container result')
    return saved, raw

#tạo đầu vào để ghi vào file completion.json
def _completion_document(
    store: Storage, pointer: dict, request: dict, digest: str, result: dict, result_raw: bytes,
) -> dict:
    if result['container_state'] != 'exited' or result['exit_code'] != 0:
        raise ValueError('Only a successfully exited container can complete profiling')

    def content_hash(document: object) -> str:
        # Request values have already passed through JSON. Hash their contents,
        # independent of formatting or dictionary insertion order.
        raw = json.dumps(document, ensure_ascii=False, sort_keys=True,
                         separators=(',', ':'), allow_nan=False).encode('utf-8')
        return hashlib.sha256(raw).hexdigest()

    return {
        'record_version': 1, 'stage': 'SOURCE_PROFILE', 'status': 'SUCCEEDED',
        **{key: request[key] for key in (
            'silver_build_id', 'execution_id', 'stage_attempt_id', 'attempt_no',
            'snapshot_id', 'input_fingerprint', 'build_request_ref', 'build_request_sha256',
            'spark_image', 'spark_version',
        )},
        'request_ref': pointer['profile_request_ref'], 'request_sha256': digest,
        'code_sha256': content_hash(request['code']),
        'config_sha256': content_hash(request['config']),
        'dependencies_sha256': content_hash(request['dependencies']),
        'container_id': result['container_id'], 'container_state': result['container_state'],
        'exit_code': result['exit_code'],
        'container_result_ref': store.uri(request['output_key'] + '/container-result.json'),
        'container_result_sha256': hashlib.sha256(result_raw).hexdigest(),
    }


def publish_completion(store: Storage, pointer: dict, outcome: dict) -> dict[str, str]:
    """Publish a stable checkpoint using successful Docker evidence, not summary.json."""
    request, digest, _, result, raw = load_container_result(store, pointer, outcome)
    document = _completion_document(store, pointer, request, digest, result, raw)
    return publish(store, request['output_key'] + '/completion.json', document)


#Kiểm tra và trả về checkpoint
def load_completion(
    store: Storage, pointer: dict, checkpoint_ref: str, checkpoint_sha256: str,
) -> dict:
    """Verify the catalog checkpoint against its request and saved container result."""
    request, digest, _, result, result_raw = load_container_result(store, pointer)
    if checkpoint_ref != store.uri(request['output_key'] + '/completion.json'):
        raise ValueError('Profile checkpoint is outside the selected attempt')
    raw = read_ref(store, checkpoint_ref)
    if hashlib.sha256(raw).hexdigest() != checkpoint_sha256:
        raise ValueError('Profile checkpoint hash differs from the catalog')
    document = json.loads(raw)
    if document != _completion_document(store, pointer, request, digest, result, result_raw):
        raise ValueError('Profile checkpoint differs from its request or container result')
    return document
