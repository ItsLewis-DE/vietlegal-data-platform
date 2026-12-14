"""Extract data tables from ordered HTML blocks and their legal owners."""

import re
from collections.abc import Iterator
from itertools import chain

TABLE_VERSION = 'legal-tables-v2'
_HEADER = re.compile(r'^(?:stt|tt|số thứ tự|nội dung|đơn vị(?: tính)?|mức phí|hồ sơ)\s*(?:$|\()', re.I)
_SERIAL = {'stt', 'tt', 'số thứ tự'}
_UNIT_LINE = re.compile(r'^đơn vị(?:\s+tính)?\s*:\s*(.+)$', re.I)
_TABLE_TITLE = re.compile(r'^bảng\s+\d+\s*[.:]', re.I)
_UNIT_TOKEN = (r'(?:(?:nghìn|ngàn|triệu|tỷ)\s+)?'
               r'(?:đồng|vnđ|vnd|usd|%|m[23²³]?|ha|km|cm|mm|kg|tấn|lần|lượt|ngày|'
               r'tháng|năm|hồ sơ|người|hệ số)')
_UNIT = re.compile(rf'{_UNIT_TOKEN}(?:\s*/\s*{_UNIT_TOKEN})*', re.I)


def _span(value: str | None, limit: int) -> int:
    raw = (value or '').strip()
    if not raw.isascii() or not raw.isdecimal():
        return 1
    raw = raw.lstrip('0')
    if len(raw) > len(str(limit)):
        return limit
    return min(max(1, int(raw or '0')), limit)


def _text(block: dict) -> str:
    """Read this caption/cell in document order, excluding nested table contents."""
    if 'text' in block:
        return block['text']
    return '\n'.join(filter(None, (_text(child) for child in block.get('blocks', ())
                                   if child['type'] != 'table')))


def _rows(table: dict, path: tuple) -> Iterator[tuple]:
    for index, child in enumerate(table['blocks']):
        if child['type'] == 'table_row':
            yield child, (*path, index), None
        elif child['type'] == 'table_section':
            for offset, row in enumerate(child['blocks']):
                if row['type'] == 'table_row':
                    yield row, (*path, index, offset), child['tag']


def _nested_tables(block: dict, path: tuple) -> Iterator[tuple]:
    before = []
    for index, child in enumerate(block.get('blocks', ())):
        child_path = (*path, index)
        if child['type'] == 'table':
            yield child, child_path, before[-2:]
        else:
            yield from _nested_tables(child, child_path)
        if 'text' in child:
            before.append(child['text'])
        else:
            before.clear()


def _caption_unit(table: dict, block_order: int, before: list) -> dict:
    captions = (_text(child) for child in table['blocks'] if child['type'] == 'table_caption')
    caption = next((text for text in captions if text), None) #Coi thử trong captions có dạng text k
    sources = {'caption': caption, 'caption_source': block_order if caption else None,
               'unit': None, 'unit_source': None}
    for order, text in reversed(before):
        match = _UNIT_LINE.fullmatch(text) #Kiểm tra có phải một dòng khai báo đơn vị tính k
        if match:
            if sources['unit'] is None:
                sources.update(unit=match[1].strip(), unit_source=order)
        elif (not sources['caption'] and len(text) <= 250 #Nếu k phải đơn vì và chưa có tiêu đề thì kiểm tra
              and (not text.endswith('.') or _TABLE_TITLE.match(text))):
            sources.update(caption=text, caption_source=order)
    return sources


#Xác định mỗi ô nằm ở hàng nào, cột nào trong bảng
def _place_cells(rows: list) -> tuple[list, list, int]:
    occupied_until = {} #Ghi nhớ những cột đang bị ô ở hàng trước chiếm do rowspan.
    placed, nested = [], [] #chứa thông tin của các hàng đã xử lý, chứa các bảng lồng tìm thấy trong ô
    width = 0 #Theo dõi độ rộng của bảng
    for r, (row, row_path, _) in enumerate(rows): #Bắt đầu duyệt lần lượt các hàng
        col = 0 #Cột dự kiến bắt đầu đặt ô
        anchors = []
        for index, block in enumerate(row['blocks']):
            if block['type'] != 'table_cell':
                continue
            attrs = block['attributes']
            rs = _span(attrs.get('rowspan'), len(rows) - r)
            cs = _span(attrs.get('colspan'), 1000)
            # A malformed span may overlap an active cell in the middle of its width.
            candidate = col #Số thứ tự của cột đang được kiểu tra
            while candidate - col < cs:
                if occupied_until.get(candidate, 0) > r:
                    col = candidate + 1
                candidate += 1 #Tăng lên để kiểm tra cột tiếp theo
            cell = {'row': r, 'col': col, 'rowspan': rs, 'colspan': cs,
                    'child_path': [*row_path, index], 'dom_path': block['dom_path'],
                    'tag': block['tag'], 'text': _text(block)}
            anchors.append(cell)
            for inner, inner_path, before in _nested_tables(block, (*row_path, index)):
                nested.append((inner, inner_path, before, [r, col]))
            for c in range(col, col + cs):
                occupied_until[c] = r + rs
            col += cs
            width = max(width, col)
        placed.append(anchors)
    return placed, nested, width


#Nếu hàng có thẻ thead thì là header
#Nếu hàng đầu có rowspan từ 2 đến 4 thì là header
#Nếu hàng đầu có tag là th hoặc match với regrex header thì trả về hàng đầu
def _header_rows(rows: list, placed: list) -> list[int]:
    explicit = [index for index, (_, _, section) in enumerate(rows) if section == 'thead']
    if explicit or not rows:
        return explicit
    first = placed[0]
    depth = max((cell['rowspan'] for cell in first), default=1)
    if 2 <= depth <= 4 and depth < len(rows):
        return list(range(depth))
    if any(cell['tag'] == 'th' or _HEADER.match(cell['text']) for cell in first):
        return [0]
    return []


def _column_info(placed: list, headers: list, width: int, block_order: int, meta: dict) -> list:
    columns = [{'col': col, 'column_headers': [], 'unit': meta['unit'],
                'unit_source': meta['unit_source']} for col in range(width)]
    for r in headers:
        for cell in placed[r]:
            text = cell['text']
            if not text:
                continue
            unit = next((part.strip() for part in re.findall(r'\(([^()]*)\)', text)
                         if _UNIT.fullmatch(part.strip())), None)
            for col in range(cell['col'], cell['col'] + cell['colspan']):
                column = columns[col]
                column['column_headers'].append(text)
                if unit:
                    column.update(unit=unit, unit_source=block_order)
    return columns


def _describe_cells(placed: list, columns: list, headers: list) -> None:
    # Some source tables pad the right margin with empty td elements.
    content_width = max((cell['col'] + cell['colspan'] for row in placed
                         for cell in row if cell['text']), default=0) #dùng để nhận diện hàng nhóm
    #vị trí ngay sau cột cuối cùng mà ô có chữ phủ tới
    #vd nếu là 3 thì nooijd ung có chữ đi tới hết cột 2
    label_col = next((col['col'] for col in columns
                      if not any(h.strip('. ').casefold() in _SERIAL for h in col['column_headers'])), None) #code dùng cái này để làm row_label
    header_set = set(headers)
    group, label, label_end = None, None, 0 #tên nhóm hiện tại, tên nhãn hàng hiện tại, chỉ số hàng đầu tiên mà nhãn hiện tại k còn áp dụng
    for r, row in enumerate(placed):
        if r in header_set:
            for cell in row:
                cell['role'] = 'header'
            continue
        nonempty = [cell for cell in row if cell['text']]
        is_group = (len(nonempty) == 1 and nonempty[0]['colspan'] > 1
                    and nonempty[0]['colspan'] >= content_width - 1)
        if is_group:
            group = nonempty[0]['text']
            label, label_end = None, 0
        else:
            for cell in row:
                if label_col is not None and cell['col'] <= label_col < cell['col'] + cell['colspan']:
                    label, label_end = cell['text'] or None, r + cell['rowspan']
                    break
        for cell in row:
            column = columns[cell['col']]
            cell.update(role='group_row' if is_group else 'data', row_group=group,
                        row_label=label if r < label_end else None,
                        column_headers=column['column_headers'], unit=column['unit'],
                        unit_source=column['unit_source'])


def _extract(table: dict, order: int, path: tuple, owner: dict, before: list,
             warnings: list, parent: dict | None = None) -> Iterator[dict]:
    meta = _caption_unit(table, order, before) #Thông tin của caption và đơn vị tính của bảng
    rows = list(_rows(table, path))
    placed, nested, width = _place_cells(rows) #Thu thập thôn tin của từng ô, biết ô nào ô gộp
    headers = _header_rows(rows, placed) #Xác định những hàng nào là hàng tiêu đề của bảng
    if not headers:
        warnings.append({'code': 'AMBIGUOUS_HEADER', 'block': order, 'child_path': list(path),
                         'dom_path': table['dom_path']}) 
    columns = _column_info(placed, headers, width, order, meta) #Tạo thông tin mô tả cho từng cột trong bảng
    _describe_cells(placed, columns, headers) #gắn thêm ý nghĩa cho từng ô trong bảng
    yield {**owner, **meta, 'table_block': order, 'child_path': list(path), 'dom_path': table['dom_path'],
           'header_rows': headers, 'header_row_count': len(headers), 'columns': columns,
           'cells': list(chain.from_iterable(placed)), **(parent or {})}
    for inner, inner_path, preceding, cell in nested:
        parent_ref = {'parent_table_block': order, 'parent_table_path': list(path), 'parent_cell': cell}
        yield from _extract(inner, order, inner_path, owner, [(order, t) for t in preceding],
                            warnings, parent_ref)


def _source_order(ref: dict) -> tuple:
    return ref['block'], ref.get('child_path', []), ref.get('line', 0), ref.get('segment', 0)

#parsed cho chứa bảng và nôi dung của bảng
#structure cho biết bảng đó thuộc component hoặc node nào
def extract_legal_tables(parsed: dict, structure: dict) -> dict:
    warnings = list(structure['warnings'])
    tables = []
    result = {'table_version': TABLE_VERSION, 'parser_version': parsed['parser_version'],
              'structure_version': structure['structure_version'], 'status': 'extracted',
              'tables': tables, 'warnings': warnings}
    if parsed['status'] != 'parsed':
        return {**result, 'status': 'failed', 'error_code': parsed['error_code']}

    blocks = {block['order']: block for block in parsed['blocks']}
    sources = []
    for owner in chain(structure['components'], structure['nodes']):
        for ref in owner['sources']:
            sources.append((ref, owner))
    before = [] #lưu các dòng trước để tìm caption và unit của bảng
    last_owner = None #Giúp viết parser đã chuyển sang node or component khác
    for ref, owner in sorted(sources, key=lambda pair: _source_order(pair[0])):
        if owner['id'] != last_owner:
            before.clear()
            last_owner = owner['id']
        order = ref['block']
        path = tuple(ref.get('child_path', ()))
        block = blocks[order] #Lấy block chứa nó
        for index in path:
            block = block['blocks'][index] #đi tới block của bảng 
        if ref.get('role') == 'data':
            identity = {'component_id': owner.get('component_id', owner['id']),
                        'owner_node_id': owner['id'] if 'component_id' in owner else None}
            tables.extend(_extract(
                block,     # Dictionary của bảng, chứa các hàng và ô
                order,     # Số thứ tự block ngoài cùng chứa bảng
                path,      # Đường đi đến bảng bên trong block
                identity,  # ID component và node sở hữu bảng
                before,    # Tối đa 2 dòng chữ gần bảng
                warnings   # Danh sách cảnh báo để hàm có thể thêm vào
            ))
        if ('text' in block and ref != owner.get('heading_source') and 'segment' not in ref
                and not ('parent_id' in owner and owner['dom_path'] == ref['dom_path']
                         and owner.get('line') == ref.get('line'))):
            before.append((order, block['text'].splitlines()[ref['line'] - 1].strip()))
            before = before[-2:]
        else:
            before.clear()
    tables.sort(key=lambda table: (table['table_block'], table['child_path']))
    return result
