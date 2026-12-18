"""P3-07 publication and recovery using only checkpoint JSON."""
import hashlib
import json
import unittest
from unittest.mock import patch
from uuid import uuid4

from bronze.storage import Storage
from orchestration import pipeline
from orchestration.requests import RequestStore
from silver import manifest
from silver.builds import InvalidTransition
from silver.profile_report import publish


class MemoryStore(Storage):
    def __init__(self, bucket):
        super().__init__(None, bucket=bucket)
        self.objects = {}

    def create_json(self, key, document):
        self.objects.setdefault(key, json.dumps(document).encode())

    def read_bytes(self, key):
        if key not in self.objects:
            raise FileNotFoundError(key)
        return self.objects[key]


def fixture(ops, mode):
    parse = {'parse_mode': mode, 'parser_spec': {'pipeline_version': '1.0.0'}}
    if mode == 'sample':
        parse['sample'] = {'sample_id': 'sample-01', 'selected_count': 1}
    build = dict(silver_build_id='a' * 64, execution_id=str(uuid4()), bronze_run_id='br1',
                 snapshot_id='b' * 64, transform_spec_hash='c' * 64, input_fingerprint='d' * 64,
                 silver_bucket='silver', code={}, dependencies={}, inputs={}, spark_image='image',
                 spark_version='4.1.1', config={'parse_documents': parse} if mode else {})
    request = publish(ops, 'build-request.json', build)
    pointer = dict(silver_build_id=build['silver_build_id'], execution_id=build['execution_id'],
                   execution_status='RUNNING', build_request_ref=request['ref'], build_request_sha256=request['sha256'])
    outputs = {
        'profile': {}, 'lineage': {'content': {'rows': {}, 'occurrences': {}}},
        'normalize': {'metadata': {'rows': {}}},
        'reconcile': {'documents': {}, 'source_dispositions': {}, 'quarantine': {'prefix': 'docs'}},
        'relationships': {'relationships': {}, 'quarantine': {'prefix': 'edges'}},
    }
    if mode:
        outputs['parse'] = {'build_documents': {}, 'parse_artifacts': {}}
    for name, datasets in outputs.items():
        checkpoint = {'stage_attempt_id': str(uuid4())}
        if name != 'profile':
            checkpoint.update(report_ref=ops.uri(name + '/report.json'), report_sha256='f' * 64, outputs=datasets)
        if name == 'parse':
            checkpoint['counts'] = {'selected': 1, 'parsed': 1, 'skipped': 0, 'failed': 0}
        link = publish(ops, name + '/completion.json', checkpoint)
        pointer[name + '_completion_ref'] = link['ref']
        pointer[name + '_completion_sha256'] = link['sha256']
    return build, pointer


class SilverManifestTests(unittest.TestCase):
    def test_scopes_and_producer(self):
        for mode in (None, 'sample', 'full'):
            with self.subTest(mode=mode):
                ops, silver = MemoryStore('ops'), MemoryStore('silver')
                build, pointer = fixture(ops, mode)
                artifact = manifest.publish_manifest(ops, silver, build, pointer)
                raw, = silver.objects.values()
                doc = json.loads(raw)
                self.assertEqual(doc['selection']['parse_mode'], mode or 'disabled')
                self.assertEqual('parse_artifacts' in doc['outputs'], bool(mode))
                self.assertEqual(doc['outputs']['document_quarantine']['prefix'], 'docs')
                self.assertEqual(doc['outputs']['relationship_quarantine']['prefix'], 'edges')
                producer = {**build, 'current_execution_id': build['execution_id']}
                self.assertTrue(manifest.verify_manifest(silver, producer, **artifact))
                self.assertFalse(manifest.verify_manifest(silver, dict(producer, current_execution_id='other'), **artifact))
                self.assertFalse(manifest.verify_manifest(silver, dict(producer, snapshot_id='other'), **artifact))
                silver.objects[next(iter(silver.objects))] = raw + b' '
                self.assertFalse(manifest.verify_manifest(silver, producer, **artifact))

    def test_lost_put_and_commit_replies(self):
        ops, silver = MemoryStore('ops'), MemoryStore('silver')
        build, pointer = fixture(ops, 'full')
        def lost_reply(*args):
            MemoryStore.create_json(silver, *args)
            raise TimeoutError

        with (patch.object(pipeline, 'stores', return_value=(None, RequestStore(ops))),
              patch.object(pipeline, 'Storage', return_value=silver),
              patch.object(pipeline, 'BuildCatalog') as catalog):
            with self.assertRaises(InvalidTransition):
                pipeline.publish_silver(pointer, pointer, None)
            with patch.object(silver, 'create_json', side_effect=lost_reply):
                with self.assertRaises(TimeoutError):
                    pipeline.publish_silver(pointer, pointer, pointer)
            catalog.assert_not_called()
            raw, = silver.objects.values()
            # Publication retries need the build request but no stage outputs.
            ops.objects = {'build-request.json': ops.objects['build-request.json']}
            commit = catalog.return_value.succeed
            commit.side_effect = [ConnectionError(), dict(status='SUCCEEDED',
                silver_manifest_ref=silver.uri(next(iter(silver.objects))),
                silver_manifest_sha256=hashlib.sha256(raw).hexdigest())]
            with self.assertRaises(ConnectionError):
                pipeline.publish_silver(pointer, pointer, pointer)
            result = pipeline.publish_silver(pointer, pointer, pointer)
            self.assertEqual(result['execution_status'], 'SUCCEEDED')
            for call in commit.call_args_list:
                self.assertEqual(call.args, (build['execution_id'],))
                self.assertEqual(call.kwargs['manifest_sha256'], result['silver_manifest_sha256'])
            with self.assertRaises(ValueError):
                pipeline.publish_silver(pointer, pointer, dict(pointer, parse_completion_ref='other'))

    def test_reuse_requires_no_new_publication(self):
        with patch.object(pipeline, 'stores') as stores:
            for status in ('REUSED', 'SUCCEEDED'):
                pointer = dict(execution_status=status, silver_manifest_ref='s3://silver/old')
                self.assertEqual(pipeline.publish_silver(pointer, None, None), pointer)
            stores.assert_not_called()
