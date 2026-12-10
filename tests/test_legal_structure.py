import unittest

from silver.parser.legal_structure import build_legal_structure
from silver.parser.html_blocks import parse_html_blocks


class MentionAddressTests(unittest.TestCase):
    def test_address_separators_and_amendment_role(self):
        cases = (
            ('Khoản 2, Điều 2 được sửa đổi', None, '2', '2', 'amendment_target'),
            ('Theo điểm a, khoản 2, Điều 5', 'a', '2', '5', 'reference'),
            ('Theo điểm a Điều 5', 'a', None, '5', 'reference'),
            ('Theo khoản 2 Điều 5', None, '2', '5', 'reference'),
        )
        for text, point, clause, article, role in cases:
            with self.subTest(text=text):
                parsed = {
                    'parser_version': 'test', 'status': 'parsed', 'warnings': [],
                    'blocks': [{'order': 1, 'type': 'paragraph', 'dom_path': '/p', 'text': text}],
                }
                mentions = build_legal_structure(parsed)['mentions']
                self.assertEqual(len(mentions), 1)
                mention = mentions[0]
                self.assertEqual((mention['point'], mention['clause'], mention['article'], mention['role']),
                                 (point, clause, article, role))

    def test_invisible_characters_and_noscript(self):
        html = '<p>\xad\xad\xad\xad\xad\xad\xad\xad Chương I</p><p>A\u200b\u200c\u200d\ufeffB</p><noscript>Điều 99. Ẩn</noscript>'
        parsed = parse_html_blocks(html)
        self.assertEqual([block['text'] for block in parsed['blocks']], ['Chương I', 'AB'])
        nodes = build_legal_structure(parsed)['nodes']
        self.assertEqual([(node['type'], node['label']) for node in nodes], [('chapter', 'Chương I')])

    def test_document_without_articles(self):
        parsed = parse_html_blocks('<p>CHỈ THỊ</p><p>1. Công việc</p><p>a) Chi tiết</p><p>2. Công việc khác</p>')
        result = build_legal_structure(parsed)
        nodes = result['nodes']
        self.assertEqual(result['status'], 'structured')
        self.assertEqual([(n['type'], n['label']) for n in nodes],
                         [('clause', '1.'), ('point', 'a)'), ('clause', '2.')])
        self.assertEqual([n['parent_id'] for n in nodes], ['c1', nodes[0]['id'], 'c1'])
        self.assertEqual(result['warnings'], [])

    def test_roman_sections_and_article_mode(self):
        html = '<p>I. Chung</p><p>1. Phạm vi</p><p>a) Chi tiết</p><p>II. Thực hiện</p><p>1. Tổ chức</p>'
        nodes = build_legal_structure(parse_html_blocks(html))['nodes']
        self.assertEqual([(n['type'], n['label']) for n in nodes],
                         [('section', 'I.'), ('clause', '1.'), ('point', 'a)'),
                          ('section', 'II.'), ('clause', '1.')])
        self.assertEqual(nodes[1]['parent_id'], nodes[0]['id'])
        self.assertEqual(nodes[4]['parent_id'], nodes[3]['id'])
        result = build_legal_structure(parse_html_blocks('<p>I. Đầu</p><p>1. Thiếu cha</p><p>Điều 1. Nội dung</p><p>a) Trực tiếp</p>'))
        self.assertEqual([(n['type'], n['label']) for n in result['nodes']],
                         [('article', 'Điều 1'), ('point', 'a)')])
        self.assertEqual(result['warnings'][0]['code'], 'UNCERTAIN_PARENT')
        self.assertEqual(build_legal_structure(parse_html_blocks('<p>i. chữ thường</p>'))['nodes'], [])

    def test_quote_children_remain_under_quote(self):
        html = '<p>Điều 1. Sửa đổi khoản 2 Điều 5 như sau:</p><p>“2. Nội dung</p><p>a) Chi tiết.”</p>'
        nodes = build_legal_structure(parse_html_blocks(html))['nodes']
        self.assertEqual([n['type'] for n in nodes], ['article', 'replacement_quote', 'clause', 'point'])
        self.assertEqual(nodes[2]['parent_id'], nodes[1]['id'])
        self.assertEqual(nodes[3]['parent_id'], nodes[2]['id'])

    def test_amendment_quote_introductions(self):
        introductions = (
            'Sửa đổi, bổ sung Khoản 3, Điều 2:',
            'Sửa đổi, bổ sung Khoản 3, Điều 2 như sau',
            'Sửa đổi, bổ sung Khoản 3, Điều 2 như sau:',
        )
        for intro in introductions:
            for inline in (False, True):
                with self.subTest(intro=intro, inline=inline):
                    content = f'{intro} “3. Nội dung mới.”' if inline else f'{intro}</p><p>“3. Nội dung mới.”'
                    result = build_legal_structure(parse_html_blocks(f'<p>Điều 1. Sửa đổi</p><p>{content}</p>'))
                    quotes = [node for node in result['nodes'] if node['type'] == 'replacement_quote']
                    self.assertEqual(len(quotes), 1)
                    target = next(m for m in result['mentions'] if m['text'] == 'Khoản 3, Điều 2')
                    self.assertEqual(target['role'], 'amendment_target')
                    self.assertEqual(quotes[0]['target_mention_ids'], [target['id']])

        result = build_legal_structure(parse_html_blocks('<p>Điều 1. Nội dung</p><p>Theo Điều 2:</p><p>“3. Nội dung.”</p>'))
        self.assertFalse(any(n['type'] == 'replacement_quote' for n in result['nodes']))

    def test_attached_component_after_multiple_title_lines(self):
        html = ('<p>QUYẾT ĐỊNH</p><p>Điều 1. Ban hành</p><p>QUY CHẾ</p>'
                '<p>Đánh giá mức độ</p><p>các Sở, Ban, Ngành</p>'
                '<p>(Ban hành kèm theo Quyết định số 13)</p><p>Điều 1. Nội dung</p>')
        result = build_legal_structure(parse_html_blocks(html))
        self.assertEqual([c['type'] for c in result['components']], ['decision', 'regulation'])
        self.assertEqual([n['component_id'] for n in result['nodes']], ['c1', 'c2'])
        self.assertFalse(any(w['code'] == 'REPEATED_LABEL' for w in result['warnings']))

    def test_component_lookahead_boundaries(self):
        barriers = (
            '<p>Điều 2. Nội dung</p>',
            '<table><tr><td>Thông tin</td></tr></table>',
            ''.join(f'<p>Dòng {i}</p>' for i in range(5)),
        )
        for barrier in barriers:
            with self.subTest(barrier=barrier):
                html = ('<p>QUYẾT ĐỊNH</p><p>Điều 1. Ban hành</p><p>QUY CHẾ</p>'
                        + barrier + '<p>(Kèm theo Quyết định số 13)</p>')
                result = build_legal_structure(parse_html_blocks(html))
                self.assertEqual(len(result['components']), 1)

    def test_component_lookahead_accepts_fifth_unit(self):
        html = ('<p>QUYẾT ĐỊNH</p><p>Điều 1. Ban hành</p><p>QUY CHẾ</p>'
                + ''.join(f'<p>Dòng {i}</p>' for i in range(4))
                + '<p>(Kèm theo Quyết định số 13)</p>')
        result = build_legal_structure(parse_html_blocks(html))
        self.assertEqual([c['type'] for c in result['components']], ['decision', 'regulation'])

    def test_attached_document_titles(self):
        for title in ('BỘ THỦ TỤC', 'DANH MỤC', 'ĐỀ ÁN', 'KẾ HOẠCH',
                      'CHƯƠNG TRÌNH', 'BẢNG GIÁ', 'QUY CHUẨN', 'BIỂU MẪU'):
            with self.subTest(title=title):
                base = '<p>QUYẾT ĐỊNH</p><p>Điều 1. Ban hành</p>'
                result = build_legal_structure(parse_html_blocks(
                    base + f'<p>{title} ÁP DỤNG</p><p>(Ban hành kèm theo Quyết định số 1)</p>'))
                self.assertEqual([c['type'] for c in result['components']], ['decision', 'attachment'])
                result = build_legal_structure(parse_html_blocks(base + f'<p>{title} ÁP DỤNG</p>'))
                self.assertEqual(len(result['components']), 1)


if __name__ == '__main__':
    unittest.main()
