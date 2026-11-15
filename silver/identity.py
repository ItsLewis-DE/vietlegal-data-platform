from collections.abc import Mapping
import hashlib
import json
import re
from pathlib import Path

from silver.builds import BuildSpec


IDENTITY_VERSION = 'silver-identity-v1'


def canonical_bytes(value: object) -> bytes:
    """Stable JSON: UTF-8, sorted string keys, compact, no NaN/Infinity.

    Lists retain order. Only lists which represent sets (such as files)
    are sorted by their specific identity functions. Null/empty, integer/float
    and distinct Unicode strings remain distinct. Unsupported types fail.
    """
    def normalize(item):
        if isinstance(item, Mapping):
            if any(not isinstance(key, str) for key in item):
                raise ValueError('Canonical JSON object keys must be strings')
            return {key: normalize(value) for key, value in item.items()}
        if isinstance(item, (list, tuple)):
            return [normalize(value) for value in item]
        if item is None or type(item) in (str, bool, int, float):
            return item
        raise ValueError(f'Unsupported identity value type: {type(item).__name__}')

    return json.dumps(normalize(value), ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False).encode('utf-8')

#kind có thể là snapshot, input, transform hoặc build
def identity_hash(kind: str, payload: object) -> str:
    """Version and domain separate identity digests; return lowercase SHA-256."""
    return hashlib.sha256(canonical_bytes({
        'algorithm': IDENTITY_VERSION, 'kind': kind, 'payload': payload,
    })).hexdigest()

def _require_verified(download_result: Mapping) -> None:
    if download_result.get('status') != 'VERIFIED':
        raise ValueError('download_ingestion() must return VERIFIED before computing Silver identity')


#snapshot_id giúp nhận diện nguồn Silver xử lí
def snapshot_id(source_plan: Mapping) -> str:
    """Identify the pinned source and config/split membership, not its run."""
    pairs = [(item.get('config'), item.get('split'))
             for item in source_plan.get('files')]
    return identity_hash('snapshot', {
        key: source_plan.get(key)
        for key in ('repo_type', 'repo_id', 'source_revision', 'scope')
    } | {'configs': sorted(pairs)})


def input_fingerprint(download_result: Mapping) -> str:
    """Hash recorded measurements, never read the referenced source objects."""
    _require_verified(download_result)
    files = []
    for item in download_result.get('files'):
        size = item.get('actual_size_bytes')
        if type(size) is not int or size <= 0:
            raise ValueError('actual_size_bytes must be a positive integer')
        files.append({
            key: item.get(key)
            for key in ('config', 'split', 'source_path')
        } | {'size_bytes': size, 'sha256': item.get('actual_sha256')})
    keys = [(item['config'], item['split'], item['source_path']) for item in files]
    if len(set(keys)) != len(keys):
        raise ValueError('Duplicate file entries cannot define an input fingerprint')
    files.sort(key=lambda item: (item['config'], item['split'], item['source_path']))
    return identity_hash('input', files)


def transform_spec_hash(
    *, source_files: Mapping[str, str | Path], config: Mapping,
    dependencies: Mapping[str, str],
) -> str:
    """Hash processing file bytes, configuration and dependency versions.

    Logical file names are stable across checkout locations. The caller must
    provide all relevant files and use the same code/config for the job.
    """
    if not isinstance(source_files, Mapping) or not source_files:
        raise ValueError('source_files must list the relevant processing code')
    if not isinstance(dependencies, Mapping) or not dependencies:
        raise ValueError('dependencies must record the relevant runtime/library versions')
    if not isinstance(config, Mapping):
        raise ValueError('transform config must be a mapping')
    code_hashes = {}
    for name, path in source_files.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError('Code component names must be nonempty strings')
        digest = hashlib.sha256()
        with Path(path).open('rb') as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b''):
                digest.update(chunk)
        code_hashes[name] = digest.hexdigest()
    transform_spec = {'code_hashes': code_hashes, 'config': config, 'dependencies': dependencies}
    return identity_hash('transform', transform_spec)


def silver_build_id(snapshot: str, transform: str) -> str:
    """Fingerprint is deliberately separate so P1-07 can detect source conflicts."""
    return identity_hash('build', {
        'snapshot_id': snapshot,
        'transform_spec_hash': transform,
    })


def make_build_spec(
    *, download_result: Mapping, source_plan: Mapping,
    source_files: Mapping[str, str | Path], config: Mapping,
    dependencies: Mapping[str, str],
) -> BuildSpec:
    """Receive the direct download result; return the P1-04 BuildSpec.

    Pair the in-memory arguments by run and commit to avoid caller mix-ups.
    Do not recheck plan/source-lock hashes, file status/footer/size against the
    source or fetch any object. No identity is based on the whole report JSON.
    """
    _require_verified(download_result)
    for key in ('run_id', 'source_revision'):
        value = download_result.get(key)
        if source_plan.get(key) != value:
            raise ValueError(f'download_result and source_plan must have the same {key}')
    snapshot = snapshot_id(source_plan) #Bộ dữ liệu nguồn được chọn
    fingerprint = input_fingerprint(download_result) #Nội dung của các file đã tải
    transform = transform_spec_hash(source_files=source_files, config=config, dependencies=dependencies)
    return BuildSpec(
        silver_build_id=silver_build_id(snapshot, transform),
        snapshot_id=snapshot, transform_spec_hash=transform,
        input_fingerprint=fingerprint,
    )
