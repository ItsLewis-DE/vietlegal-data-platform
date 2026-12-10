"""Extract ordered blocks from the recovered HTML DOM of one document."""

from collections.abc import Iterator
import re
import unicodedata

from lxml import etree, html as lxml_html


PARSER_VERSION = 'legal-html-blocks-v2'
_HEADINGS = {'h1', 'h2', 'h3', 'h4', 'h5', 'h6'}
_HIDDEN = {'script', 'style', 'template', 'noscript'}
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
_INVISIBLE = re.compile(r'[\xad\u200b\u200c\u200d\ufeff]')
_SPACES = re.compile(r' +')
_TABLE_SCAFFOLDING = {'table_caption', 'table_section', 'table_row', 'table_cell'}
_ARTICLE_HEADING = re.compile(r'^\s*(?:điều\s+\d+\w*(?:[.:]\s|$)|chương\s+[ivxlcdm]+\b)', re.I | re.M)
_NATIONAL_HEADER = re.compile(
    r'^\s*(?:cộng h(?:òa|oà) xã hội chủ nghĩa việt nam\b'
    r'|độc lập\s*[-–—]\s*tự do\s*[-–—]\s*hạnh phúc\b)', re.I | re.M,
)
_SIGNATURE = re.compile(r'^\s*(?:nơi nhận\s*(?::|$)|(?:tm|kt|tl|tuq)\.)|\(\s*đã ký\s*\)', re.I | re.M)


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
    cleaned = _INVISIBLE.sub('', ''.join(pending))
    text = '\n'.join(_SPACES.sub(' ', line).strip(' ') for line in cleaned.split('\n')).strip()
    pending.clear()
    if not text:
        return []
    return [{
        'type': 'heading' if element.tag in _HEADINGS else 'paragraph',
        'tag': element.tag, 'dom_path': element.getroottree().getpath(element),
        'text': unicodedata.normalize('NFC', text),
    }]


def _unwrap_table(blocks: list[dict]) -> Iterator[dict]:
    for block in blocks:
        if block['type'] in _TABLE_SCAFFOLDING:
            yield from _unwrap_table(block['blocks'])
        else:
            yield block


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
    if kind == 'table' and any('detailcontent' in element.get(name, '').casefold().split()
                               for name in ('class', 'id')):
        return list(_unwrap_table(blocks))

    # Keep even an empty cell so later steps retain its column position.
    attributes = {name: element.get(name) for name in _ATTRIBUTES.get(element.tag, ()) if name in element.attrib}
    block = {
        'type': kind, 'tag': element.tag, 'dom_path': element.getroottree().getpath(element),
        'attributes': attributes, 'blocks': blocks,
    }
    if kind == 'table':
        block['table_role'] = 'data'
    return [block]


def _layout_rows(table: dict) -> list[list[dict]]:
    """Return rows from tables with ordinary cells and no caption or header."""
    rows = []
    for block in table['blocks']:
        parts = block['blocks'] if block['tag'] in {'tbody', 'tfoot'} else [block]
        for part in parts:
            if part['type'] != 'table_row': #bắt buộc phải có hàng
                return []
            if not part['blocks']:
                continue #Bỏ qua hàng rỗng và xét các hàng tiếp theo
            if any(cell['tag'] != 'td' for cell in part['blocks']): #bắt buộc phải có cột
                return []
            rows.append(part['blocks']) #Dữ liệu của 1 hàng trong bảng
    return rows


def _table_role(table: dict) -> str:
    rows = _layout_rows(table)
    if not 1 <= len(rows) <= 4 or any(len(row) > 3 for row in rows):
        return 'data'
    content = list(_unwrap_table(table['blocks']))
    if any(block['type'] == 'table' for block in content):
        return 'data'
    text = '\n'.join(block['text'] for block in content if 'text' in block)
    if _ARTICLE_HEADING.search(text):
        return 'data'
    if _NATIONAL_HEADER.search(text):
        return 'layout_header'
    if _SIGNATURE.search(text):
        return 'layout_footer'
    return 'data'


def _wraps_article(table: dict) -> bool:
    rows = _layout_rows(table)
    if not rows or any(len(row) != 1 for row in rows):
        return False
    for row in rows:
        attrs = row[0]['attributes']
        if any(attrs.get(name, '1').strip() != '1' for name in ('rowspan', 'colspan')):
            return False

    content = list(_unwrap_table(table['blocks']))
    text_blocks = [block for block in content if 'text' in block]
    return len(text_blocks) >= 2 and (
        any(block['type'] == 'heading' or _ARTICLE_HEADING.search(block['text']) for block in text_blocks)
        or any(block['type'] == 'table' for block in content)
    )


def _document_blocks(body: etree._Element) -> list[dict]:
    blocks = _blocks(body)
    for block in blocks:
        if block['type'] == 'table':
            block['table_role'] = _table_role(block)

    content = [block for block in blocks if block.get('table_role') not in {'layout_header', 'layout_footer'}]
    if len(content) != 1 or content[0]['type'] != 'table' or not _wraps_article(content[0]):
        return blocks

    #Nếu block sau khi lọc header mà vẫn còn bảng thì tiếp tục unwrap
    wrapper = content[0]
    promoted = list(_unwrap_table(wrapper['blocks']))
    for block in promoted:
        if block['type'] == 'table':
            block['table_role'] = _table_role(block)
    index = blocks.index(wrapper)
    return blocks[:index] + promoted + blocks[index + 1:]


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
    blocks = _document_blocks(body) if body is not None else []
    if not blocks:
        return {**result, 'error_code': 'NO_CONTENT_BLOCKS'}
    return {**result, 'status': 'parsed', 'blocks': [
        {'order': order, **block} for order, block in enumerate(blocks, 1)
    ]}
