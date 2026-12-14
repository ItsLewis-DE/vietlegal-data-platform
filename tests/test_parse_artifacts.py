import json
import unittest
from unittest.mock import patch

from silver.parser.artifacts import (
    make_parse_artifact_id, make_parser_spec, parse_document,
)


def excerpt(artifact, item):
    text = artifact['normalized_text']
    return '\n'.join(text[s['start']:s['end']] for s in item['source_spans'])


class ParseArtifactTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spec = make_parser_spec()
        cls.context = {'namespace': 'repo', 'silver_build_id': 'B1', 'snapshot_id': 'S1'}

    def document(self, html, **changes):
        return {
            'id': '00123', 'content_status': 'matched', 'content_html': html,
            'metadata_locator': {'row_hash': 'M1', 'row_hash_version': 'v1', 'bronze_run_id': 'R1'},
            'content_locator': {'object_ref': 's3://bronze/R1/content.parquet'}, **changes,
        }

    def parse(self, html, **changes):
        return parse_document(self.document(html, **changes), self.context, self.spec)

    def test_identity_and_build_provenance(self):
        html = '<p>Điều 1. Một văn bản.</p>'
        result = self.parse(html)
        self.assertEqual(result, parse_document(self.document(html), self.context, make_parser_spec()))
        self.assertEqual(json.loads(json.dumps(result)), result)
        build = result['build_document']
        artifact = result['parse_artifact']
        self.assertEqual(build['document_key'], 'repo:00123')
        self.assertEqual(build['parse_artifact_id'], artifact['parse_artifact_id'])
        self.assertEqual(build['parse_status'], 'parsed')
        self.assertNotIn('content_locator', artifact)

        moved = self.document(html, content_locator={'object_ref': 's3://bronze/R2/content.parquet'})
        moved['metadata_locator']['bronze_run_id'] = 'R2'
        context = {**self.context, 'silver_build_id': 'B2', 'snapshot_id': 'S2'}
        later = parse_document(moved, context, self.spec)
        self.assertEqual(later['parse_artifact'], artifact)
        self.assertEqual(later['build_document']['document_version_id'], build['document_version_id'])
        self.assertEqual(later['build_document']['content_locator'], moved['content_locator'])
        self.assertEqual(later['build_document']['metadata_locator']['bronze_run_id'], 'R2')

        moved['metadata_locator']['row_hash'] = 'M2'
        changed = parse_document(moved, context, self.spec)
        self.assertNotEqual(changed['build_document']['document_version_id'], build['document_version_id'])
        self.assertEqual(changed['parse_artifact'], artifact)
        for other in (self.parse(html + ' '), self.parse(html, id='123')):
            self.assertNotEqual(other['build_document']['document_version_id'], build['document_version_id'])
            self.assertNotEqual(other['parse_artifact']['parse_artifact_id'], artifact['parse_artifact_id'])
            self.assertEqual(other['parse_artifact']['nodes'][0]['id'], artifact['nodes'][0]['id'])
        new_id = make_parse_artifact_id(build['document_key'], artifact['html_hash'], 'new-spec')
        self.assertNotEqual(new_id, artifact['parse_artifact_id'])

    def test_manual_version_changes_artifact_only(self):
        html = '<p>Điều 1. Nội dung</p>'
        before = self.parse(html)
        with patch('silver.parser.artifacts.PARSER_VERSION', 'next-version'):
            spec = make_parser_spec()
            with self.assertRaisesRegex(ValueError, 'Parser spec'):
                self.parse(html)
            after = parse_document(self.document(html), self.context, spec)
        self.assertEqual(after['parse_artifact']['pipeline_version'], 'next-version')
        self.assertNotEqual(spec['parser_spec_hash'], self.spec['parser_spec_hash'])
        self.assertNotEqual(before['parse_artifact']['parse_artifact_id'],
                            after['parse_artifact']['parse_artifact_id'])
        self.assertEqual(before['build_document']['document_version_id'],
                         after['build_document']['document_version_id'])

    def test_incompatible_parser_spec_cannot_label_new_output(self):
        stale = make_parser_spec()
        stale['parser_spec_hash'] = 'old-hash'
        with self.assertRaisesRegex(ValueError, 'Parser spec'):
            parse_document(self.document('<p>Văn bản</p>'), self.context, stale)
        self.assertEqual(self.spec, make_parser_spec())

    def test_node_links_and_repeated_headings(self):
        artifact = self.parse(
            '<p>QUYẾT ĐỊNH</p><p>Điều 1. Nội dung</p><p>1. Theo Điều 5.</p>'
            '<table><tr><td>Theo Điều 6</td></tr></table>'
            '<p>QUY ĐỊNH</p><p>(Kèm theo Quyết định số 1)</p><p>Điều 1. Phạm vi</p>'
        )['parse_artifact']
        first, clause, second = artifact['nodes']
        self.assertNotEqual(first['component_id'], second['component_id'])
        self.assertNotEqual(first['id'], second['id'])
        self.assertTrue(all('node_id' not in node for node in artifact['nodes']))
        self.assertEqual(first['parent_id'], first['component_id'])
        self.assertEqual(clause['parent_id'], first['id'])
        self.assertEqual(artifact['tables'][0]['owner_node_id'], clause['id'])
        self.assertEqual([m['source_node_id'] for m in artifact['mentions']], [clause['id']] * 2)
        self.assertEqual(excerpt(artifact, first), 'Điều 1. Nội dung')
        self.assertNotIn('Phạm vi', excerpt(artifact, artifact['components'][0]))

    def test_mention_offsets_after_label_segment_and_quote(self):
        artifact = self.parse(
            '<p>Điều 1. Theo Điều 5 và Điều 5.<br><br>'
            '1. Sửa đổi Điều 2 như sau: “Điều 2. Theo khoản 2 Điều 4.”</p>'
        )['parse_artifact']
        first, second, target, quoted = artifact['mentions']
        self.assertEqual([first['match_start'], second['match_start']], [13, 23])
        self.assertEqual([target['segment'], quoted['segment']], [1, 2])
        self.assertEqual(quoted['line'], 3)
        for mention in artifact['mentions']:
            self.assertEqual(excerpt(artifact, mention), mention['text'])
        quote = next(n for n in artifact['nodes'] if n['type'] == 'replacement_quote')
        self.assertEqual(excerpt(artifact, quote), '“Điều 2. Theo khoản 2 Điều 4.”')
        self.assertEqual(quote['target_mention_ids'], [target['id']])

    def test_nested_table_cell_and_repeated_amounts(self):
        artifact = self.parse(
            '<p>PHỤ LỤC I</p><ul><li><table><tbody>'
            '<tr><th rowspan="2">Hồ sơ</th><th colspan="2">Mức phí</th></tr>'
            '<tr><th>Cấp mới</th><th>Cấp lại</th></tr>'
            '<tr><td>A</td><td>50.000</td><td>50.000</td></tr>'
            '<tr><td>Trước<table><tr><td>Theo Điều 7</td></tr></table>Sau</td><td></td><td>B</td></tr>'
            '</tbody></table></li></ul>'
        )['parse_artifact']
        outer, inner = artifact['tables']
        self.assertEqual(excerpt(artifact, outer),
                         'Hồ sơ\tMức phí\nCấp mới\tCấp lại\nA\t50.000\t50.000\nTrước\nTheo Điều 7\nSau\t\tB')
        self.assertEqual(artifact['normalized_text'].count('Theo Điều 7'), 1)
        self.assertEqual(excerpt(artifact, inner), 'Theo Điều 7')
        self.assertEqual(excerpt(artifact, artifact['mentions'][0]), 'Điều 7')
        self.assertEqual(len(outer['cells'][-3]['source_spans']), 2)
        for table in artifact['tables']:
            for cell in table['cells']:
                self.assertEqual(excerpt(artifact, cell), cell['text'])
        amounts = [c for c in outer['cells'] if c['text'] == '50.000']
        self.assertNotEqual(amounts[0]['source_spans'], amounts[1]['source_spans'])

    def test_unicode_and_blocks_only(self):
        artifact = self.parse('<p>🌐 A\u0301</p><p>🌐 Á</p>')['parse_artifact']
        self.assertEqual(artifact['normalized_text'], '🌐 Á\n🌐 Á')
        self.assertEqual(artifact['blocks'][1]['source_spans'], [{'start': 4, 'end': 7}])
        self.assertEqual(artifact['structure_status'], 'blocks_only')
        self.assertEqual(artifact['tables'], [])

    def test_skips_and_failures_keep_build_record(self):
        versions = set()
        with patch('silver.parser.html_blocks.parse_html_blocks') as parser:
            for status, html in [('missing_content_in_snapshot', None), ('content_conflict', None),
                                 ('matched', None), ('matched', ''), ('matched', ' ')]:
                result = self.parse(html, content_status=status, content_locator=None)
                build = result['build_document']
                self.assertEqual(build['parse_status'], 'skipped')
                self.assertTrue(build['error_code'])
                self.assertIsNone(result['parse_artifact'])
                self.assertIsNone(build['parse_artifact_id'])
                versions.add(build['document_version_id'])
            parser.assert_not_called()
        self.assertEqual(len(versions), 5)
        failed = self.parse('<p>&nbsp;</p>')
        self.assertEqual(failed['build_document']['parse_status'], 'failed')
        self.assertEqual(failed['build_document']['error_code'], 'NO_CONTENT_BLOCKS')
        self.assertIsNone(failed['build_document']['parse_artifact_id'])
        self.assertIsNone(failed['parse_artifact'])
