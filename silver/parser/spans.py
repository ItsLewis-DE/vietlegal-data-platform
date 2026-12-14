"""Map P3-01 block addresses to Unicode character ranges in one normalized text."""

from collections.abc import Iterator
from itertools import chain

SPAN_VERSION = 'legal-spans-v1'


class SpanError(ValueError):
    """A parser reference cannot be reconciled with the source text."""


def _span(start: int, end: int) -> dict:
    return {'start': start, 'end': end}


def build_normalized_text(blocks: list[dict]) -> tuple[str, dict]:
    """Annotate the fresh P3-01 tree and index positions by (order, child_path).

    Every leaf contributes its text once. Empty cells still take a column, and a
    table nested within a cell stays between the surrounding paragraphs.
    """
    parts = [] #Chứa các đoạn text để cuối cùng ghép lại
    index = {} #Tra cứu block và vị trí các dòng
    cursor = 0 #số kí tự đã ghi vào chuỗi

    def append(text: str) -> None:
        nonlocal cursor
        parts.append(text)
        cursor += len(text)

    def visit(block: dict, order: int, path: tuple) -> None:
        start = cursor
        lines = []
        if 'text' in block:
            text = block['text']
            position = start
            for line in text.split('\n'):
                lines.append((position, position + len(line)))
                position += len(line) + 1
            append(text)
        else:
            separator = '\t' if block['type'] == 'table_row' else '\n'
            for i, child in enumerate(block['blocks']):
                if i:
                    append(separator)
                visit(child, order, (*path, i))
        block['source_spans'] = [_span(start, cursor)]
        index[order, path] = (block, lines) #Giúp biết được order của block và path thì có thể tìm nhanh được span của cái block đó

    for i, block in enumerate(blocks):
        if i:
            append('\n')
        visit(block, block['order'], ())
    return ''.join(parts), index


def _resolve(index: dict, order: int, ref: dict) -> tuple[dict, list]:
    entry = index.get((order, tuple(ref.get('child_path', ()))))
    if entry is None or entry[0]['dom_path'] != ref['dom_path']:
        raise SpanError('Invalid block locator')
    return entry


def _source_spans(index: dict, ref: dict) -> list[dict]:
    block, lines = _resolve(index, ref['block'], ref)
    if 'line' not in ref:
        return block['source_spans']
    if not 1 <= ref['line'] <= len(lines):
        raise SpanError('Invalid source line')
    start, end = lines[ref['line'] - 1]
    left = ref.get('match_start', ref.get('line_start', 0))
    right = ref.get('match_end', ref.get('line_end', end - start))
    if not 0 <= left <= right <= end - start:
        raise SpanError('Invalid character range in source line')
    return [_span(start + left, start + right)]


def _check_text(text: str, spans: list[dict], expected: str) -> None:
    excerpt = '\n'.join(text[s['start']:s['end']] for s in spans)
    if excerpt != expected:
        raise SpanError('Source spans do not reproduce the parsed text')


def attach_structure_spans(structure: dict, index: dict, text: str) -> None:
    """Keep direct sources on nodes. Components and replacement quotes cover their children."""
    components = {component['id']: component for component in structure['components']}
    for owner in chain(components.values(), structure['nodes']):
        spans = []
        for ref in owner['sources']: #Duyệt các đối tượng bên trong cái owner này
            ref['source_spans'] = _source_spans(index, ref) #gắn span vào từng đối tượng con bên trong
            spans.extend(ref['source_spans'])
        owner['source_spans'] = spans
        if 'component_id' in owner:
            components[owner['component_id']]['source_spans'].extend(spans)

    quotes = {}
    for node in structure['nodes']:
        if node['type'] == 'replacement_quote':
            quotes[node['id']] = node
        elif node['parent_id'] in quotes:
            quote = quotes[node['parent_id']]
            quote['source_spans'].extend(node['source_spans'])
            quotes[node['id']] = quote
    for owner in chain(components.values(), structure['nodes']):
        owner['source_spans'].sort(key=lambda span: span['start'])

    for mention in structure['mentions']:
        mention['source_spans'] = _source_spans(index, mention)
        _check_text(text, mention['source_spans'], mention['text'])


def _cell_spans(block: dict) -> Iterator[dict]:
    """Mirror legal_tables._text: nested tables have their own cells."""
    if 'text' in block:
        yield from block['source_spans']
    for child in block.get('blocks', ()):
        if child['type'] != 'table':
            yield from _cell_spans(child)

#dam bao o cua bang cha va o cua bang con deu duoc gan source_spans
def attach_table_spans(tables: list[dict], index: dict, text: str) -> None:
    for table in tables:
        order = table['table_block']
        block, _ = _resolve(index, order, table) #Tim block tuong ung chua bang do
        table['source_spans'] = block['source_spans']
        for cell in table['cells']:
            source, _ = _resolve(index, order, cell) #Tra ve block nguon cua o trong index
            cell['source_spans'] = list(_cell_spans(source))
            _check_text(text, cell['source_spans'], cell['text'])
