import unittest

from silver.parser.legal_structure import build_legal_structure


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


if __name__ == '__main__':
    unittest.main()
