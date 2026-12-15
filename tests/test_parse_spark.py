"""Local Spark smoke tests with temporary Parquet and synthetic P2-08 files."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

try:
    from pyspark.sql import SparkSession
except ImportError:
    SparkSession = None

from silver import parse_report
from silver.identity import canonical_bytes
from silver.jobs.parse import parse_documents


class LocalFiles:
    """Expose local files to the same inventory reader used for MinIO."""

    def __init__(self):
        self.client = self
        self.bucket = 'silver'

    def get_paginator(self, name):
        return self

    def paginate(self, Bucket, Prefix):
        yield {'Contents': [{'Key': str(file).lstrip('/'), 'Size': file.stat().st_size}
                            for file in Path('/' + Prefix).rglob('*') if file.is_file()]}

    def iter_bytes(self, key):
        yield Path('/' + key).read_bytes()

    def uri(self, key):
        return '/' + key


@unittest.skipUnless(SparkSession, 'Requires Spark')
class ParseSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master('local[1]').appName('parse-test')
                     .config('spark.sql.shuffle.partitions', '2').config('spark.ui.enabled', 'false')
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_parse_documents(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, RAG_MANIFEST_DIR=folder):
            path = folder + '/documents'
            source = self.spark.createDataFrame([
                ('001', 'matched', '<p>Điều 1. Nội dung.</p>', ('a', 'v1'), ('b', 'v1')),
                ('002', 'content_conflict', None, ('c', 'v1'), None),
                ('003', 'matched', '<p>&nbsp;</p>', ('d', 'v1'), ('e', 'v1')),
                ('004', 'matched', '<p>Khác</p>', ('f', 'v1'), ('g', 'v1')),
            ], 'id string, content_status string, content_html string, '
               'metadata_locator struct<row_hash:string,row_hash_version:string>, '
               'content_locator struct<row_hash:string,row_hash_version:string>')
            source.write.parquet(path)
            dataset = {'row_count': 4, 'schema': self.spark.read.parquet(path).schema.jsonValue(),
                       'files': [{'ref': str(p), 'sha256': hashlib.sha256(p.read_bytes()).hexdigest(),
                                  'size_bytes': p.stat().st_size} for p in Path(path).glob('*.parquet')]}
            request = {'inputs': {'documents': dataset}, 'silver_build_id': 'build', 'snapshot_id': 'snap'}
            for mode, ids, counts in [('full', [], (4, 2, 1, 1)), ('sample', ['001', '002'], (2, 1, 1, 0)),
                                      ('empty', ['002'], (1, 0, 1, 0))]:
                conf = {'parse_mode': 'full'}
                if ids:
                    sid = 'sample-' + ('1' if mode == 'sample' else '2') * 20
                    members = [{'id': ident, 'split': 'dev', 'group_id': ident} for ident in ids]
                    selection = hashlib.sha256(canonical_bytes(['snap', members])).hexdigest()
                    manifest = {'sample_id': sid, 'snapshot_id': 'snap', 'source_repo_id': 'repo',
                                'selection_sha256': selection, 'documents': members}
                    raw = json.dumps(manifest).encode()
                    dest = Path(folder) / sid
                    dest.mkdir()
                    (dest / 'manifest.json').write_bytes(raw)
                    (dest / 'selection-report.json').write_text(json.dumps({
                        'sample_id': sid, 'manifest_sha256': hashlib.sha256(raw).hexdigest(),
                        'selection_sha256': selection, 'selected_count': len(ids),
                    }))
                    conf = {'parse_mode': 'sample', 'sample_id': sid}
                request['config'] = parse_report.settings(conf, 'snap', 'repo')
                root = folder + '/' + mode + '/'
                request['data_output_prefix'] = root
                report = parse_documents(self.spark, request, LocalFiles())
                self.assertEqual(report['counts'], dict(zip(('selected', 'parsed', 'skipped', 'failed'), counts)))
                for name, data in report['outputs'].items():
                    parse_report.check_dataset(data, root + name + '/',
                                               shard_count=16 if data['row_count'] else None)
                if counts[1]:
                    row = self.spark.read.parquet(root + 'parse_artifacts').where("document_key='repo:001'").first()
                    self.assertEqual(json.loads(row.nodes)[0]['id'], 'c1:n1')
                    self.assertEqual(row.shard_id, int(hashlib.sha256(b'repo:001').hexdigest(), 16) % 16)
