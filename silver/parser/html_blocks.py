"""Extract ordered blocks from the recovered HTML DOM of one document."""

from collections.abc import Iterator
import re

from lxml import etree, html as lxml_html


PARSER_VERSION = 'legal-html-blocks-v1'
_HEADINGS = {'h1', 'h2', 'h3', 'h4', 'h5', 'h6'}
_HIDDEN = {'script', 'style', 'template'}
_STRUCTURES = {
    'ol': 'list', 'ul': 'list', 'dl': 'list',
    'li': 'list_item', 'dt': 'list_item', 'dd': 'list_item',
    'table': 'table', 'caption': 'table_caption',
    'thead': 'table_section', 'tbody': 'table_section', 'tfoot': 'table_section',
    'tr': 'table_row', 'th': 'table_cell', 'td': 'table_cell',
}
_BOUNDARIES = _HEADINGS | _STRUCTURES.keys() | {
    'address', 'article', 'aside', 'blockquote', 'center', 'div', 'fieldset',
    'figcaption', 'figure', 'footer', 'header', 'hr', 'main', 'nav',
    'p', 'pre', 'section',
}
_ATTRIBUTES = {
    'ol': ('start', 'reversed', 'type'), 'li': ('value',),
    'th': ('rowspan', 'colspan', 'scope', 'headers'), 'td': ('rowspan', 'colspan', 'headers'),
}
_WHITESPACE = re.compile(r'\s+')
_SPACES = re.compile(r' +')


#lấy nội dung bên trong element theo đúng thứ tự xuất hi
def _parts(element: etree._Element) -> Iterator[str | etree._Element]:
    """Yield text in DOM order, stopping at each structural block."""
    if element.text:
        yield _WHITESPACE.sub(' ', element.text)
    for child in element:
        if child.tag == 'br':
            yield '\n'
        elif child.tag in _BOUNDARIES:
            yield child
        elif isinstance(child.tag, str) and child.tag not in _HIDDEN:
            yield from _parts(child)
        if child.tail:
            yield _WHITESPACE.sub(' ', child.tail)


def _take_text(element: etree._Element, pending: list[str]) -> list[dict]:
    text = '\n'.join(_SPACES.sub(' ', line).strip(' ') for line in ''.join(pending).split('\n')).strip()
    pending.clear()
    if not text:
        return []
    return [{
        'type': 'heading' if element.tag in _HEADINGS else 'paragraph',
        'tag': element.tag, 'dom_path': element.getroottree().getpath(element), 'text': text,
    }]


def _blocks(element: etree._Element) -> list[dict]:
    blocks = []
    pending = []
    for part in _parts(element):
        if isinstance(part, str):
            pending.append(part)
        else:
            blocks.extend(_take_text(element, pending))
            blocks.extend(_blocks(part))
    blocks.extend(_take_text(element, pending))

    kind = _STRUCTURES.get(element.tag)
    if kind is None:
        return blocks

    # Keep even an empty cell so later steps retain its column position.
    attributes = {name: element.get(name) for name in _ATTRIBUTES.get(element.tag, ()) if name in element.attrib}
    return [{
        'type': kind, 'tag': element.tag, 'dom_path': element.getroottree().getpath(element),
        'attributes': attributes, 'blocks': blocks,
    }]


def parse_html_blocks(html: str) -> dict:
    """Return JSON-ready blocks and diagnostics without loading document metadata."""
    result = {'parser_version': PARSER_VERSION, 'status': 'failed', 'blocks': [], 'warnings': []}
    if not html.strip():
        return {**result, 'error_code': 'EMPTY_HTML'}

    parser = lxml_html.HTMLParser(encoding='utf-8', recover=True, no_network=True)
    try:
        document = lxml_html.document_fromstring(html.encode('utf-8'), parser=parser)
    except (etree.LxmlError, UnicodeError):
        return {**result, 'error_code': 'HTML_PARSE_ERROR'}

    if any(entry.level_name == 'FATAL' for entry in parser.error_log):
        return {**result, 'error_code': 'HTML_PARSE_ERROR'}
    if parser.error_log:
        result['warnings'] = [{
            'code': 'HTML_RECOVERED', 'parser_codes': sorted({entry.type_name for entry in parser.error_log}),
        }]

    body = document.find('body')
    blocks = _blocks(body) if body is not None else []
    if not blocks:
        return {**result, 'error_code': 'NO_CONTENT_BLOCKS'}
    return {**result, 'status': 'parsed', 'blocks': [
        {'order': order, **block} for order, block in enumerate(blocks, 1)
    ]}
