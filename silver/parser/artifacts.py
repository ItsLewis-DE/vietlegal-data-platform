"""Build a deterministic parse artifact and the current build's document record."""

import hashlib

from silver.identity import identity_hash
from silver.parser import legal_structure, legal_tables, spans

# Bump this version whenever a change can affect the full parser output.
PARSER_VERSION = '1.0.0'


def make_parser_spec() -> dict:
    """Identify the full parser separately from the HTML block parser."""
    return {
        'pipeline_version': PARSER_VERSION,
        'parser_spec_hash': identity_hash('parser-spec', PARSER_VERSION),
    }


def make_document_key(namespace: str, source_doc_id: str) -> str:
    """The namespace is a source repo ID. Preserve leading zeroes in the original ID."""
    if not isinstance(namespace, str) or not namespace.strip() or ':' in namespace:
        raise ValueError('Invalid source namespace')
    if not isinstance(source_doc_id, str) or not source_doc_id.strip():
        raise ValueError('Expected a nonempty string document ID')
    return f'{namespace}:{source_doc_id}'

#Nếu document_ver_id mà thay đổi nghĩa là có thể cần phải parse lại
def make_document_version_id(document_key: str, metadata_locator: dict,
                             content_status: str, html_hash: str | None) -> str:
    return identity_hash('document-version', {
        'document_key': document_key,
        'metadata_hash': metadata_locator['row_hash'],
        'metadata_hash_version': metadata_locator['row_hash_version'],
        'content_status': content_status,
        'html_hash': html_hash,
    })

#Kiểm tra coi parse hay html có khác k
#Key này giúp biết được nó nên parse lại hay k
def make_parse_artifact_id(document_key: str, html_hash: str, parser_spec_hash: str) -> str:
    """Available before parsing, independent of the current build and metadata."""
    return identity_hash('parse-artifact', {
        'document_key': document_key,
        'html_hash': html_hash,
        'parser_spec_hash': parser_spec_hash,
    })


def _parse_content(parsed: dict) -> dict:
    structure = legal_structure.build_legal_structure(parsed)
    extracted = legal_tables.extract_legal_tables(parsed, structure)
    tables = extracted['tables'] #List các bảng được sắp theo vị trí trong document
    text, index = spans.build_normalized_text(parsed['blocks']) #Trả về toàn bộ chữ trong block đó kèm theo index để có thể dưa vào block order và path tìm được span của nó
    spans.attach_structure_spans(structure, index, text) #Câp nhật thẳng vào structure
    spans.attach_table_spans(tables, index, text) #Cập nhật span vào trong table
    return {
        'status': 'parsed', 'structure_status': structure['status'],
        'parser_version': parsed['parser_version'], 'structure_version': structure['structure_version'],
        'table_version': extracted['table_version'], 'span_version': spans.SPAN_VERSION,
        'normalized_text': text, 'blocks': parsed['blocks'],
        'components': structure['components'], 'nodes': structure['nodes'],
        'mentions': structure['mentions'], 'tables': tables, 'warnings': extracted['warnings'],
    }

#Nhận từng dòng trong file documents
def parse_document(document: dict, context: dict, parser_spec: dict) -> dict:
    """Process one P2-04 documents row. Only build_document carries Bronze locators."""
    key = make_document_key(context['namespace'], document['id'])
    html = document['content_html']
    status = document['content_status']
    html_hash = hashlib.sha256(html.encode('utf-8')).hexdigest() if html is not None else None
    version = make_document_version_id(key, document['metadata_locator'], status, html_hash)
    build_document = {
        'silver_build_id': context['silver_build_id'], 'snapshot_id': context['snapshot_id'],
        'document_key': key, 'document_version_id': version, 'content_status': status,
        'metadata_locator': document['metadata_locator'], 'content_locator': document['content_locator'],
        'parse_artifact_id': None, 'parse_status': 'skipped', 'error_code': None,
    } #Bản ghi theo dỗi mọt văn  bản trong lần vuild Silver hiện tại
    result = {'build_document': build_document, 'parse_artifact': None}
    if status != 'matched':
        build_document['error_code'] = status.upper()
        return result
    if html is None or not html.strip():
        build_document['error_code'] = 'EMPTY_HTML'
        return result
    
    if parser_spec != make_parser_spec():
        raise ValueError('Parser spec does not match the current parser version')
    # Airflow builds the spec without loading Spark's HTML dependency.
    from silver.parser import html_blocks

    spec_hash = parser_spec['parser_spec_hash']
    artifact_id = make_parse_artifact_id(key, html_hash, spec_hash) 
    try:
        parsed = html_blocks.parse_html_blocks(html)
        if parsed['status'] != 'parsed':
            build_document.update(parse_status='failed', error_code=parsed['error_code'])
            return result
        content = _parse_content(parsed)
    except spans.SpanError:
        build_document.update(parse_status='failed', error_code='INVALID_SOURCE_SPAN')
        return result
    except RecursionError:
        build_document.update(parse_status='failed', error_code='HTML_NESTING_TOO_DEEP')
        return result

    build_document.update(parse_status='parsed', parse_artifact_id=artifact_id)
    result['parse_artifact'] = {
        'document_key': key, 'parse_artifact_id': artifact_id,
        'html_hash': html_hash, **parser_spec, **content,
    }
    return result
