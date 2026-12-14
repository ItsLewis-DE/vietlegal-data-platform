import re
from collections.abc import Iterator

STRUCTURE_VERSION = 'legal-structure-v2'
_NUMBER = r'[0-9]+[a-zđ]?'
_LETTER = r'[a-zđ]'
_ADDRESS = re.compile(
    rf'\b(?:điểm\s+(?P<point>{_LETTER})\b(?:(?:\s*,\s*|\s+)khoản\s+(?P<point_clause>{_NUMBER})\b)?'
    rf'(?:(?:\s*,\s*|\s+)điều\s+(?P<point_article>{_NUMBER})\b)?'
    rf'|khoản\s+(?P<clause>{_NUMBER})\b(?:(?:\s*,\s*|\s+)điều\s+(?P<clause_article>{_NUMBER})\b)?'
    rf'|điều\s+(?P<article>{_NUMBER})\b)', re.I)
_AMEND = r'(?:sửa đổi(?:,?\s*(?:và\s+)?bổ sung)?|bổ sung|thay thế|bãi bỏ)'
_BEFORE_TARGET = re.compile(rf'\b{_AMEND}\s*$', re.I)
_AFTER_TARGET = re.compile(rf'^\s+(?:được|bị)\s+{_AMEND}\b', re.I)
_BEFORE_REFERENCE = re.compile(r'\b(?:theo|tại|căn cứ|quy định ở|phù hợp với|dẫn chiếu đến)\s*$', re.I)
_INTRO = re.compile(r'\bnhư sau\s*:?\s*$', re.I)
_INLINE_QUOTE = re.compile(r'\bnhư sau\s*:?\s*(?=[“"])', re.I)
_INLINE_COLON_QUOTE = re.compile(r':\s*(?=[“"])')
_UPPER_LEVEL = re.compile(
    r'^(?P<label>(?P<kind>phần|chương|mục|tiểu mục)\s+(?:thứ\s+\w+|[ivxlcdm]+|\d+[a-zđ]?))'
    r'(?=$|[.:\s–-])', re.I)
_ARTICLE = re.compile(rf'^(Điều\s+{_NUMBER})(?=$|[.:](?:\s|$))', re.I)
_ROMAN_SECTION = re.compile(r'^([IVXLCDM]+\.)(?=\s|$)')
_CLAUSE = re.compile(r'^(\d+[a-zđ]?\.)(?=\s|$)', re.I)
_POINT = re.compile(r'^([a-zđ]\))(?=\s|$)', re.I)
_LEVEL_NAMES = {'phần': 'part', 'chương': 'chapter', 'mục': 'section', 'tiểu mục': 'subsection'}
_RANK = {kind: index for index, kind in enumerate(
    ('part', 'chapter', 'section', 'subsection', 'article', 'clause', 'point'))}
_COMPONENT_TITLES = {
    'quyết định': 'decision', 'quy định': 'regulation', 'quy chế': 'regulation',
    'hướng dẫn': 'guidance', 'điều lệ': 'charter',
}
_ATTACHMENT_TITLES = (
    'bộ thủ tục', 'danh mục', 'đề án', 'kế hoạch', 'chương trình',
    'bảng giá', 'quy chuẩn', 'biểu mẫu',
)
_ATTACHED = re.compile(r'^\(?\s*(?:ban hành\s+)?kèm theo\b', re.I)
_APPENDIX = re.compile(r'^phụ lục(?:\s+(?:[ivxlcdm]+|\d+|[a-zđ]))?(?:$|\s*[:.–-]\s*.+$)', re.I)


def _units(block: dict, order: int, path: tuple = ()) -> Iterator[tuple[dict, str, str]]:
    """Keep tables intact. List children share the outer order and carry their own path."""
    ref = {'block': order, 'dom_path': block['dom_path']}
    if path:
        ref['child_path'] = list(path)
    if 'text' in block:
        for line_no, line in enumerate(block['text'].splitlines(), 1):
            if line.strip():
                location = {**ref, 'line': line_no}
                intro = _INLINE_QUOTE.search(line)
                if not intro:
                    colon = _INLINE_COLON_QUOTE.search(line)
                    if colon and re.search(_AMEND, line[:colon.start()], re.I):
                        intro = colon
                if intro:
                    # Keep offsets in the original P3-01 line, before stripping either segment.
                    first = line[:intro.end()].rstrip()
                    second = line[intro.end():].lstrip()
                    yield {**location, 'segment': 1, 'line_end': len(first)}, block['type'], first
                    yield {**location, 'segment': 2, 'line_start': len(line) - len(second)}, block['type'], second
                else:
                    yield location, block['type'], line.strip()
    elif block['type'] == 'table':
        yield ref, block['table_role'], ''
    else:
        for index, child in enumerate(block['blocks']):
            yield from _units(child, order, (*path, index))
        if not block['blocks']:
            yield ref, block['type'], ''

#kind là tên cấp. VD: tên cấp: chương, nhãn: chương I
def _heading(text: str, allow_roman: bool = False) -> tuple[str, str]:
    match = _UPPER_LEVEL.match(text) #tìm các cấp như: phần, chương, mục ở đầu văn bản
    if match:
        return _LEVEL_NAMES[match['kind'].casefold()], match['label'] #Đổi kind sang loại mà code sử dụng. VD như chương: chapter
    if allow_roman:
        match = _ROMAN_SECTION.match(text)
        if match:
            return 'section', match[1]
    for kind, pattern in (('article', _ARTICLE), ('clause', _CLAUSE), ('point', _POINT)):
        match = pattern.match(text)
        if match:
            return kind, match[1]
    return '', ''


#Đi qua các block con bên trong bảng và lấy ra từng dòng chữ kèm theo vị trí
def _table_text(block: dict, ref: dict) -> Iterator[tuple[dict, str]]:
    """Extract mentions in cells without changing the outer provision hierarchy."""
    for index, child in enumerate(block.get('blocks', ())):
        location = {**ref, 'dom_path': child['dom_path'], 'child_path': [*ref.get('child_path', []), index]}
        for number, line in enumerate(child.get('text', '').splitlines(), 1):
            yield {**location, 'line': number}, line
        yield from _table_text(child, location)

#Để xác định có phải tiêu đề của một component hay k
def _component_kind(text: str, following: str, first: bool) -> str:
    if _APPENDIX.fullmatch(text): #Nhận diện tiêu đề phụ lục
        return 'appendix'
    title = text.casefold()
    if first and title in _COMPONENT_TITLES:
        return _COMPONENT_TITLES[title]
    if _ATTACHED.match(following): #Kiểm tra dòng kế tiếp có kèm theo k
        for prefix, kind in _COMPONENT_TITLES.items():
            if title == prefix or title.startswith(prefix + ' '):
                return kind
        for prefix in _ATTACHMENT_TITLES:
            if title == prefix or title.startswith(prefix + ' '):
                return 'attachment'
    return ''


def _mentions(text: str, ref: dict, owner: dict, first_id: int, *, offset: int = 0) -> list[dict]:
    found = []
    for match in _ADDRESS.finditer(text):
        before, after = text[:match.start()], text[match.end():] #Lấy 2 phần gần mention để đoán vai trò của mention đó
        if _BEFORE_TARGET.search(before) or _AFTER_TARGET.match(after):
            role = 'amendment_target' #đối tượng bị tác động
        elif _BEFORE_REFERENCE.search(before):
            role = 'reference' #đối tượng được reference
        else:
            role = 'unspecified' #không xác định được vai trò
        found.append({
            'id': f'm{first_id + len(found)}', 'source_node_id': owner.get('id') if 'parent_id' in owner else None,
            'component_id': owner.get('component_id', owner['id']), **ref, 'text': match[0],
            'match_start': offset + match.start(), 'match_end': offset + match.end(),
            'article': match['article'] or match['clause_article'] or match['point_article'],
            'clause': match['clause'] or match['point_clause'], 'point': match['point'], 'role': role,
        })
    return found


class _Tree:
    def __init__(self, warnings: list, has_articles: bool = True):
        self.components = [] #Lưu các phần lớn
        self.nodes = [] #Lưu các node trong cây cấu trúc như chương, điều,.. Mỗi node có id và parent_id
        self.mentions = [] #Lưu các văn bản nhắc đến địa chỉ pháp lý
        self.warnings = list(warnings)
        self.stack = [] #Phần tử cuối của nó là node hiện tại. Khi gặp một khoản mới, bỏ các cấp k phù hợp khỏi stack rồi thêm khoản mới vào
        self.labels = set() #Giúp phát hiện bị trùng tag. Ví dụ cùng một điều có 2 khoản đều ghi 1.
        self.has_articles = has_articles
        self.new_component('document', '', None)

    def new_component(self, kind: str, title: str, ref: dict | None) -> None:
        self.component = {'id': f'c{len(self.components) + 1}', 'type': kind, 'title': title, 'sources': []}
        if ref:
            self.component['heading_source'] = ref
        self.components.append(self.component)
        self.stack = []

    def owner(self) -> dict:
        return self.stack[-1] if self.stack else self.component

    def node(self, kind: str, label: str, ref: dict) -> dict:
        node = {'id': f"{self.component['id']}:n{len(self.nodes) + 1}",
                'component_id': self.component['id'], 'parent_id': self.owner()['id'],
                'type': kind, 'label': label, **ref, 'sources': []}
        self.nodes.append(node)
        self.stack.append(node)
        return node

    def open_heading(self, kind: str, label: str, ref: dict) -> None:
        required_map = ({'clause': {'article'}, 'point': {'clause', 'article'}}
                        if self.has_articles else {'point': {'clause'}})
        required = required_map.get(kind)
        in_quote = bool(self.stack and self.stack[0]['type'] == 'replacement_quote')
        if required and not in_quote and not any(n['type'] in required for n in self.stack):
            self.warnings.append({'code': 'UNCERTAIN_PARENT', 'label': label, **ref})
            return
        while self.stack and _RANK.get(self.stack[-1]['type'], -1) >= _RANK[kind]:
            self.stack.pop() #Nếu như cấp của heading hiện tại lớn hơn phần tử cuối cùng trong stack thì pop ra
        key = (self.owner()['id'], kind, label.casefold())
        if key in self.labels:
            self.warnings.append({'code': 'REPEATED_LABEL', 'label': label, **ref})
        self.labels.add(key)
        self.node(kind, label, ref)


def build_legal_structure(parsed: dict) -> dict:

    result = {'structure_version': STRUCTURE_VERSION, 'parser_version': parsed['parser_version']}
    tree = _Tree(parsed['warnings'])
    #Tạo sẵn một component mặc định
    #     {
    # 'id': 'c1',
    # 'type': 'document',
    # 'title': '',
    # 'sources': [],
    # }
    if parsed['status'] != 'parsed':
        return {**result, 'status': 'failed', 'error_code': parsed['error_code'], 'components': [],
                'nodes': [], 'mentions': [], 'warnings': tree.warnings}

    units = [unit for block in parsed['blocks'] for unit in _units(block, block['order'])]
    tree.has_articles = any(_ARTICLE.match(text) for _, _, text in units if text)
    blocks_by_order = {block['order']: block for block in parsed['blocks']}
    pending_quote = None
    quote = None #Lưu node của đoạn trích đang xử lí
    enclosing_stack = [] #Lưu lại stack cây cấu trúc bên ngoài đoạn trích
    quote_depth = 0 #Theo dõi dấu ngoặc kép để xem có đóng hay chưa
    # Component: QUYẾT ĐỊNH
    # └── Node: Điều 1
    #     ├── Mention: khoản 2 Điều 5  → đối tượng sửa đổi
    #     └── Quote: nội dung sửa đổi
    #         └── Node: 2.             → khoản trong nội dung được trích
    for index, (ref, kind, text) in enumerate(units):
        if not text:
            owner = tree.component if kind in ('layout_header', 'layout_footer') else tree.owner()
            owner['sources'].append({**ref, 'role': kind})
            if kind in ('layout_header', 'layout_footer', 'data'): #Nếu như gặp bảng
                block = blocks_by_order[ref['block']] #Vì unit không giữ nội dung của các ô trong bảng
                for step in ref.get('child_path', ()):
                    block = block['blocks'][step] #Nếu bảng nằm bên trong block đó thì nó dựa vào child_path để đi vào block của bảng 
                for location, cell_text in _table_text(block, ref):
                    tree.mentions.extend(_mentions(cell_text, location, owner, len(tree.mentions) + 1)) #Hàm này trả về một list chứa các dict chứa mention và meta của nó như vị trí,..
            #Kiểm tra bảng xem có trong quote đang mwor k
            if quote is not None and (not quote['source_blocks'] or quote['source_blocks'][-1] != ref['block']):
                quote['source_blocks'].append(ref['block'])
            pending_quote = None
            continue

        if pending_quote is not None and text.startswith(('“', '"')):
            enclosing_stack = tree.stack.copy() #Sau chép để khi đọc xong quote có thể quay lại vị trí cũ
            quote = tree.node('replacement_quote', '', ref)
            tree.stack = [quote]
            quote['target_mention_ids'] = pending_quote
            quote['source_blocks'] = [] #Danh sach block thuộc quote
            opener = text[0]
            quote_depth = 0
        #Giúp đảm bảo nếu unit trc mà có pending_quote nhưng unit sau lại kh có " thì nó sẽ cho pending_quote của unit trước bằng none
        pending_quote = None #không có đoạn trích nào đang chờ được mở
        line = text
        #Có 2 trường hợp 1 là trong quote, 2 là không trong quote
        if quote is not None:
            if not quote['source_blocks'] or quote['source_blocks'][-1] != ref['block']:
                quote['source_blocks'].append(ref['block']) #Thêm block hiện tại vào quote
            if quote_depth == 0:
                line = text[1:].lstrip() #bỏ dấu quote
            if opener == '“':
                quote_depth += text.count('“') - text.count('”')
            else:
                quote_depth = (quote_depth + text.count('"')) % 2
        else: #Khi parser không ở trong quote, kiểm tra mở đầu có phải một component mới k
            following = ''
            for look in range(index + 1, min(index + 6, len(units))):
                candidate = units[look][2]
                if not candidate or _heading(candidate, allow_roman=not tree.has_articles)[0]:
                    break
                if _ATTACHED.match(candidate):
                    following = candidate
                    break
            first = tree.component['type'] == 'document' and not tree.nodes
            component_kind = _component_kind(text, following, first)
            if component_kind:
                if first:
                    tree.component.update(type=component_kind, title=text, heading_source=ref)
                else:
                    tree.new_component(component_kind, text, ref)

        level, label = _heading(line, allow_roman=not tree.has_articles and quote is None)
        if level: #Nếu là headnig thì mở node
            tree.open_heading(level, label, ref)
        owner = tree.owner()
        owner['sources'].append(ref)
        # Account for a preceding segment, the quote opener and the heading label.
        offset = ref.get('line_start', 0) + (len(text) - len(line)) + len(label)
        mentions = _mentions(line[len(label):], ref, owner, len(tree.mentions) + 1, offset=offset)
        tree.mentions.extend(mentions)

        #Kiểm tra quote đã đóng chưa
        if quote is not None and quote_depth <= 0:
            tree.stack = enclosing_stack #Khôi phục stack bên ngoài quote
            quote = None #Đánh dấu k còn quote đang mở
        #Khi mà gặp cái _INTRO thì nó bắt đầu mở quote
        elif quote is None and (_INTRO.search(line) or line.endswith(':')) and re.search(_AMEND, line, re.I):
            pending_quote = [m['id'] for m in mentions if m['role'] == 'amendment_target']
    #nếu tới cuối mà còn thấy quote đang mở thì báo lỗi
    if quote is not None:
        tree.warnings.append({'code': 'UNCLOSED_REPLACEMENT_QUOTE', 'block': quote['block']})
    status = 'structured' if tree.nodes or len(tree.components) > 1 else 'blocks_only'
    return {**result, 'status': status, 'components': tree.components, 'nodes': tree.nodes,
            'mentions': tree.mentions, 'warnings': tree.warnings}
