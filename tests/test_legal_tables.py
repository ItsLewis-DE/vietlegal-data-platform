import unittest

from silver.parser.html_blocks import parse_html_blocks
from silver.parser.legal_structure import build_legal_structure
from silver.parser.legal_tables import extract_legal_tables


def extract(html):
    parsed = parse_html_blocks(html)
    return extract_legal_tables(parsed, build_legal_structure(parsed))


class LegalTableTests(unittest.TestCase):
    def test_fee_table_keeps_each_cell_once(self):
        result = extract(
            '<p>PHỤ LỤC I</p><p>Biểu phí xử lý hồ sơ</p><p>Đơn vị: đồng/lần</p>'
            '<table><tbody><tr><td rowspan="2">Hồ sơ</td><td colspan="2">Mức phí</td></tr>'
            '<tr><td>Cấp mới</td><td>Cấp lại</td></tr>'
            '<tr><td>A</td><td>50.000</td><td>30.000</td></tr></tbody></table>')
        table, = result['tables']
        self.assertEqual(result['warnings'], [])
        self.assertEqual((table['caption'], table['caption_source']), ('Biểu phí xử lý hồ sơ', 2))
        self.assertEqual((table['unit'], table['unit_source']), ('đồng/lần', 3))
        self.assertEqual(table['header_rows'], [0, 1])
        self.assertEqual(len(table['cells']), 7)
        fee = table['cells'][-2]
        self.assertEqual((fee['row'], fee['col'], fee['row_label'], fee['unit']), (2, 1, 'A', 'đồng/lần'))
        self.assertEqual(fee['column_headers'], ['Mức phí', 'Cấp mới'])
        self.assertEqual(table['columns'][0]['column_headers'], ['Hồ sơ'])
        self.assertTrue(fee['dom_path'].startswith(table['dom_path'] + '/'))

    def test_dirty_spans_large_spans_and_ambiguous_headers(self):
        for span, expected in [('', 1), ('0', 1), ('-2', 1), ('bad', 1), ('5000', 3), ('3', 3)]:
            with self.subTest(span=span):
                result = extract(f'<table><tr><td rowspan="{span}" colspan="bad">A</td></tr>'
                                 '<tr><td>B</td></tr><tr><td></td></tr></table>')
                table, = result['tables']
                self.assertEqual(table['header_rows'], [])
                self.assertEqual(result['warnings'][-1]['code'], 'AMBIGUOUS_HEADER')
                self.assertEqual(len(table['cells']), 3)
                self.assertEqual((table['cells'][0]['rowspan'], table['cells'][0]['colspan']), (expected, 1))
                self.assertEqual(table['cells'][-1]['text'], '')
        body = '<tr><td>Dữ liệu</td></tr>' * 11
        table, = extract('<table><tr><td rowspan="10">A</td></tr>' + body + '</table>')['tables']
        self.assertEqual(table['header_row_count'], 0)
        self.assertEqual(table['cells'][10]['col'], 0)

    def test_group_changes_and_padding(self):
        table, = extract(
            '<table><tr><th>TT</th><th>Xã</th><th>Dân số</th><td></td><td></td></tr>'
            '<tr><td colspan="3">Huyện A</td><td></td><td></td></tr>'
            '<tr><td>1</td><td rowspan="2">Xã X</td><td>10</td></tr>'
            '<tr><td>2</td><td>20</td></tr>'
            '<tr><td colspan="3">Huyện B</td></tr>'
            '<tr><td>3</td><td>Xã Y</td><td>30</td></tr></table>')['tables']
        by_text = {c['text']: c for c in table['cells']}
        self.assertEqual(by_text['Huyện A']['role'], 'group_row')
        self.assertEqual(by_text['20']['row_label'], 'Xã X')
        self.assertEqual(by_text['20']['row_group'], 'Huyện A')
        self.assertEqual(by_text['30']['row_group'], 'Huyện B')

    def test_caption_filters_and_column_units(self):
        for intro in ('', '<p>' + 'x' * 251 + '</p>', '<p>Đây là một câu giải thích.</p>'):
            table, = extract('<p>PHỤ LỤC I</p>' + intro +
                             '<table><tr><td>Dữ liệu</td></tr></table>')['tables']
            self.assertIsNone(table['caption'])
        table, = extract(
            '<p>Bảng 1. Lệ phí.</p><p>Đơn vị tính: đồng</p><table><thead>'
            '<tr><td>Họ tên (ký, ghi rõ)</td><td>Mức thu (ngàn đồng/tháng)</td>'
            '<td>Tỷ lệ (%)</td><td>Lệ phí (nếu có)</td></tr></thead>'
            '<tr><td>A</td><td>100</td><td>5</td><td>10</td></tr></table>')['tables']
        self.assertEqual(table['caption'], 'Bảng 1. Lệ phí.')
        self.assertEqual([col['unit'] for col in table['columns']], ['đồng', 'ngàn đồng/tháng', '%', 'đồng'])
        self.assertEqual([col['unit_source'] for col in table['columns']], [2, 3, 3, 2])

    def test_document_order_owners_and_nested_tables(self):
        result = extract(
            '<p>Điều 2. Phí</p><ol><li><table><caption>Bảng cha</caption><tr><td>Trước'
            '<table><tr><td>Con 1</td></tr></table><table><tr><td>Con 2</td></tr></table>Sau'
            '</td></tr></table></li></ol>'
            '<p>PHỤ LỤC II</p><table><tr><td>Cuối</td></tr></table>')
        outer, nested1, nested2, appendix = result['tables']
        self.assertEqual(outer['caption'], 'Bảng cha')
        self.assertEqual(outer['cells'][0]['text'], 'Trước\nSau')
        self.assertEqual([t['cells'][0]['text'] for t in (nested1, nested2, appendix)], ['Con 1', 'Con 2', 'Cuối'])
        self.assertEqual(nested1['parent_table_path'], outer['child_path'])
        self.assertEqual(nested1['parent_table_block'], outer['table_block'])
        self.assertEqual(nested1['parent_cell'], [0, 0])
        self.assertLess(nested1['child_path'], nested2['child_path'])
        self.assertEqual(outer['owner_node_id'], nested1['owner_node_id'])
        self.assertNotEqual(outer['component_id'], appendix['component_id'])
        self.assertIsNone(appendix['owner_node_id'])

    def test_versions_failure_and_no_tables(self):
        failed = extract('')
        self.assertEqual((failed['status'], failed['error_code'], failed['tables']), ('failed', 'EMPTY_HTML', []))
        self.assertTrue(all(failed[key] for key in ('parser_version', 'structure_version', 'table_version')))
        self.assertEqual(extract('<p>Đoạn văn.</p>')['tables'], [])
