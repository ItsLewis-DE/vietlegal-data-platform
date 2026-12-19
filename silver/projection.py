"""Load the published Silver catalog in the caller's PostgreSQL transaction."""
from collections import defaultdict
from collections.abc import Iterator
import hashlib
from io import StringIO
import json
from tempfile import TemporaryFile
from urllib.parse import urlsplit

import pyarrow.parquet as pq

from bronze.storage import Storage
from silver import manifest, parse_report, reconcile_report, relationship_report
from silver.lineage import content_hash
from silver.normalize import DATE_COLUMNS, TEXT_COLUMNS
from silver.normalize_report import check_dataset
from silver.parser.artifacts import make_document_key, make_document_version_id, make_parse_artifact_id


_OUTPUTS = {
    'documents': ('reconcile', reconcile_report.STAGE_LABEL),
    'relationships': ('relationships', relationship_report.STAGE_LABEL),
    'build_documents': ('parse', parse_report.STAGE_LABEL),
    'parse_artifacts': ('parse', parse_report.STAGE_LABEL),
}
_MEMBER = ('silver_build_id', 'document_key', 'document_version_id', 'parse_artifact_id',
           'parse_status', 'error_code', 'metadata_locator', 'content_locator')
_VERSION = ('document_version_id', 'document_key', 'metadata_hash', 'metadata_hash_version',
            'html_hash', 'content_status')
_NODE = ('parse_artifact_id', 'node_id', 'component_id', 'component_type', 'component_title',
         'parent_id', 'node_type', 'label', 'dom_path', 'source_spans')
_EDGE = ('doc_id', 'relationship', 'other_doc_id', 'source_locator', 'occurrence_count',
         'source_catalog_id', 'target_catalog_id', 'source_resolution', 'target_resolution',
         'target_sample_status')


def load_manifest(store: Storage, build: dict) -> dict:
    """Use the producer recorded on the build, including on a REUSED execution."""
    producer = str(build['current_execution_id'])
    key = manifest.manifest_key(build['silver_build_id'], producer)
    if build['silver_manifest_ref'] != store.uri(key):
        raise ValueError('Unexpected projection manifest location')
    raw = store.read_bytes(key)
    if hashlib.sha256(raw).hexdigest() != build['silver_manifest_sha256']:
        raise ValueError('Projection manifest hash mismatch')
    doc = json.loads(raw)
    if (doc['record_version'] != 1 or doc['execution_id'] != producer
            or any(doc[k] != build[k] for k in manifest.IDENTITY)):
        raise ValueError('Projection manifest differs from the published build')

    config = doc['config'].get('parse_documents', {})
    mode = doc['selection']['parse_mode']
    if mode not in ('full', 'sample') or mode != config.get('parse_mode'):
        raise ValueError('Projection requires a full or sample parse')
    if doc['parser'] != config['parser_spec']:
        raise ValueError('Manifest parser differs from the selected parse configuration')
    outputs = doc['outputs']
    selected = outputs['documents']['row_count'] if mode == 'full' else config['sample']['selected_count']
    if outputs['build_documents']['row_count'] != selected:
        raise ValueError('Projection membership differs from the selected scope')
    root = store.uri(key.rsplit('/', 1)[0])
    for name, (stage, label) in _OUTPUTS.items():
        attempt = doc['stages'][stage]['stage_attempt_id']
        dataset = outputs[name]
        shards = config['shard_count'] if stage == 'parse' and dataset['row_count'] else None
        check_dataset(dataset, f'{root}/{label}/{attempt}/{name}/', shard_count=shards)
    return doc


def _batches(store: Storage, dataset: dict, columns: tuple[str, ...],
             batch_size: int = 512) -> Iterator[list[dict]]:
    """Verify each object while streaming it to a seekable Parquet input."""
    count = 0
    for item in dataset['files']:
        with TemporaryFile() as stream:
            digest = hashlib.sha256()
            for chunk in store.iter_bytes(urlsplit(item['ref']).path.removeprefix('/')):
                stream.write(chunk)
                digest.update(chunk)
            if stream.tell() != item['size_bytes'] or digest.hexdigest() != item['sha256']:
                raise ValueError(f"Parquet bytes differ from manifest for {item['ref']}")
            stream.seek(0)
            with pq.ParquetFile(stream) as parquet:
                if not set(columns).issubset(parquet.schema_arrow.names):
                    raise ValueError(f"Missing projection columns in {item['ref']}")
                for batch in parquet.iter_batches(batch_size=batch_size, columns=list(columns), use_threads=False):
                    count += batch.num_rows
                    yield batch.to_pylist()
    if count != dataset['row_count']:
        raise ValueError(f"Row count differs from manifest for {dataset['prefix']}")


def _field(value: object) -> str:
    """PostgreSQL COPY text format distinguishes NULL, empty strings and literal backslashes."""
    if value is None:
        return r'\N'
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    return str(value).replace('\\', '\\\\').replace('\t', r'\t').replace('\n', r'\n').replace('\r', r'\r')


def _copy(cursor, table: str, columns: tuple[str, ...], rows: list[dict]) -> None:
    if not rows:
        return
    # Table and column names are module constants. Values travel through COPY only.
    data = StringIO()
    for row in rows:
        data.write('\t'.join(_field(row[k]) for k in columns) + '\n')
    data.seek(0)
    cursor.copy_expert(f"COPY catalog.{table} ({', '.join(columns)}) FROM STDIN", data)


def _load_members(cursor, store: Storage, doc: dict) -> None:
    dataset = doc['outputs']['build_documents'] #Thông tin chứa các file sau khi parsed
    for rows in _batches(store, dataset, (*_MEMBER, 'snapshot_id')): #Duyệt qua từng dòng dữ liệu
        #Trả ra một list các dict - nội dung của 1 dòng
        if any(row['silver_build_id'] != doc['silver_build_id'] or row['snapshot_id'] != doc['snapshot_id']
               for row in rows):
            raise ValueError('Document membership belongs to another build')
        _copy(cursor, 'build_documents', _MEMBER, rows)


def _load_versions(cursor, build_id: str, documents: list[dict], spec_hash: str) -> None:
    """Only selected documents have a P3-05 version, including skipped and failed rows."""
    by_key = {row['document_key']: row for row in documents}
    cursor.execute('''
        SELECT document_key, document_version_id, metadata_locator, content_locator, parse_artifact_id
        FROM catalog.build_documents WHERE silver_build_id = %s AND document_key = ANY(%s)
    ''', (build_id, list(by_key)))
    versions = {}
    for member in cursor.fetchall():
        key = member['document_key']
        row = by_key[key]
        locator = row['metadata_locator']
        html = row['content_html']
        # Failed and skipped documents have no parse_artifact. Empty HTML still has a hash.
        digest = hashlib.sha256(html.encode('utf-8')).hexdigest() if html is not None else None
        version = make_document_version_id(key, locator, row['content_status'], digest)
        if (member['document_version_id'] != version or member['metadata_locator'] != locator
                or member['content_locator'] != row['content_locator']):
            raise ValueError('Document version or locators differ from selected inputs')
        if member['parse_artifact_id'] is not None and (
                not digest or member['parse_artifact_id'] != make_parse_artifact_id(key, digest, spec_hash)):
            raise ValueError('Unexpected parse artifact for document')
        versions[version] = dict(document_version_id=version, document_key=key,
                                 metadata_hash=locator['row_hash'], metadata_hash_version=locator['row_hash_version'],
                                 html_hash=digest, content_status=row['content_status'])
    if versions:
        cursor.execute('SELECT * FROM catalog.document_versions WHERE document_version_id = ANY(%s)',
                       (list(versions),))
        for saved in cursor.fetchall():
            expected = versions.pop(saved['document_version_id'])
            if any(saved[k] != expected[k] for k in _VERSION):
                raise ValueError('Existing document version differs from manifest data')
        _copy(cursor, 'document_versions', _VERSION, list(versions.values()))


def _load_documents(cursor, store: Storage, doc: dict) -> None:
    config = doc['config']['parse_documents']
    inputs = ('id', *TEXT_COLUMNS, *DATE_COLUMNS, 'metadata_locator', 'content_locator',
              'content_status', 'content_html')
    dates = tuple(field for k in DATE_COLUMNS for field in (k, k + '_raw', k + '_status'))
    columns = ('silver_build_id', 'document_key', 'source_doc_id', *TEXT_COLUMNS, *dates,
               'metadata_locator', 'content_status')
    for rows in _batches(store, doc['outputs']['documents'], inputs, batch_size=128):
        for row in rows:
            row['silver_build_id'] = doc['silver_build_id']
            row['source_doc_id'] = row['id']
            row['document_key'] = make_document_key(config['namespace'], row['id'])
            for name in DATE_COLUMNS:
                date = row[name]
                row[name] = date['parsed_value']
                row[name + '_raw'] = date['raw_value']
                row[name + '_status'] = date['parse_status']
        _copy(cursor, 'documents', columns, rows)
        _load_versions(cursor, doc['silver_build_id'], rows, config['parser_spec']['parser_spec_hash'])


def _nodes(artifact: dict) -> dict[str, dict]:
    components = {c['id']: c for c in json.loads(artifact['components'])}
    nodes = {}
    for node in json.loads(artifact['nodes']):
        component = components[node['component_id']]
        if node['id'] in nodes:
            raise ValueError('Duplicate node ID within one artifact')
        nodes[node['id']] = {
            'parse_artifact_id': artifact['parse_artifact_id'], 'node_id': node['id'],
            'component_id': component['id'], 'component_type': component['type'],
            'component_title': component['title'], 'parent_id': node['parent_id'],
            'node_type': node['type'], 'label': node['label'], 'dom_path': node['dom_path'],
            'source_spans': node['source_spans'],
        }
    return nodes


def _load_nodes(cursor, store: Storage, doc: dict) -> None:
    fields = ('parse_artifact_id', 'document_key', 'html_hash', 'parser_spec_hash', 'components', 'nodes')
    seen = set()
    for rows in _batches(store, doc['outputs']['parse_artifacts'], fields, batch_size=32):
        keys = [row['document_key'] for row in rows]
        cursor.execute('''
            SELECT b.document_key, b.parse_artifact_id, v.html_hash
            FROM catalog.build_documents b JOIN catalog.document_versions v USING (document_version_id)
            WHERE b.silver_build_id = %s AND b.document_key = ANY(%s) AND b.parse_status = 'parsed'
        ''', (doc['silver_build_id'], keys))
        members = {r['document_key']: (r['parse_artifact_id'], r['html_hash']) for r in cursor.fetchall()}
        cursor.execute('SELECT * FROM catalog.document_nodes WHERE parse_artifact_id = ANY(%s)',
                       ([r['parse_artifact_id'] for r in rows],))
        existing = defaultdict(dict)
        for node in cursor.fetchall():
            existing[node['parse_artifact_id']][node['node_id']] = node
        pending = []
        for row in rows:
            artifact = row['parse_artifact_id']
            if (artifact in seen or members.get(row['document_key']) != (artifact, row['html_hash'])
                    or row['parser_spec_hash'] != doc['parser']['parser_spec_hash']):
                raise ValueError('Parse artifact does not match the selected document')
            seen.add(artifact)
            nodes = _nodes(row)
            if artifact in existing:
                if existing[artifact] != nodes:
                    raise ValueError('Existing node set differs for the same parse artifact')
            else:
                pending.extend(nodes.values())
        _copy(cursor, 'document_nodes', _NODE, pending)
    cursor.execute('''
        SELECT count(*) AS parsed FROM catalog.build_documents
        WHERE silver_build_id = %s AND parse_status = 'parsed'
    ''', (doc['silver_build_id'],))
    if len(seen) != cursor.fetchone()['parsed']:
        raise ValueError('Missing parse artifacts for selected documents')


def _load_relationships(cursor, store: Storage, doc: dict) -> None:
    for rows in _batches(store, doc['outputs']['relationships'], _EDGE):
        for row in rows:
            row['silver_build_id'] = doc['silver_build_id']
            row['locator_hash'] = content_hash(row['source_locator'])
        _copy(cursor, 'document_relationships', ('silver_build_id', 'locator_hash', *_EDGE), rows)


def load_projection(cursor, build: dict, *, store: Storage) -> None:
    """Use the membership index when reading HTML, then validate both deferred FKs."""
    doc = load_manifest(store, build) #return về dict của file manifest
    _load_members(cursor, store, doc) #Đưa dữ liệu vào bảng build documents, đầu vào là file build_documents
    _load_documents(cursor, store, doc) #Đưa dữ liệu vào bảng documents và bảng documents_version, đầu vào là bảng documents, version_id được lấy từ bảng build_documents
    cursor.execute('SET CONSTRAINTS ALL IMMEDIATE')
    _load_nodes(cursor, store, doc) #Đầu vào là file parse_artifact, bảng đích là documents_node
    _load_relationships(cursor, store, doc) #Đầu vào là file relationships, bảng đích là document_relationships
