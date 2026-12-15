"""P3-05 local selection and recovery without Docker or external data."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from bronze.storage import Storage
from orchestration import pipeline
from orchestration.requests import RequestStore
from silver import parse_report as stage
from silver.identity import canonical_bytes
from silver.lineage import content_hash
from silver.profile_report import container_identity, publish


class MemoryStore(Storage):
    def __init__(self):
        super().__init__(None, bucket='ops')
        self.objects = {}

    def create_json(self, key, document):
        self.objects.setdefault(key, canonical_bytes(document))

    def read_bytes(self, key):
        if key not in self.objects:
            raise FileNotFoundError(key)
        return self.objects[key]


def dataset(prefix, count=1):
    return {'prefix': prefix, 'row_count': count, 'schema': {}, 'schema_sha256': content_hash({}),
            'files': [{'ref': prefix + 'part.parquet', 'size_bytes': 1, 'sha256': 'f' * 64}]}


class ParseStageTests(unittest.TestCase):
    def test_mode_validation(self):
        stage.validate_mode({})
        stage.validate_mode({'parse_mode': 'full'})
        for conf in ({'parse_mode': 'sample'}, {'parse_mode': 'other'}, {'sample_id': 'a'},
                     {'parse_mode': 'sample', 'sample_id': '../other'}, {'parse_mode': 'full', 'sample_id': 'a'}):
            with self.assertRaises(ValueError):
                stage.validate_mode(conf)

    def test_frozen_sample(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, RAG_MANIFEST_DIR=folder):
            sid = 'sample-' + 'a' * 20
            path = Path(folder) / sid
            path.mkdir()
            rows = [{'id': '001', 'group_id': '001', 'split': 'holdout'}]
            selection = hashlib.sha256(canonical_bytes(['snap', rows])).hexdigest()
            raw = json.dumps({'sample_id': sid, 'source_repo_id': 'repo', 'snapshot_id': 'snap',
                              'selection_sha256': selection, 'documents': rows}).encode()
            (path / 'manifest.json').write_bytes(raw)
            (path / 'selection-report.json').write_text(json.dumps({
                'sample_id': sid, 'selection_sha256': selection, 'selected_count': 1,
                'manifest_sha256': hashlib.sha256(raw).hexdigest(),
            }))
            config = stage.settings({'parse_mode': 'sample', 'sample_id': sid}, 'snap', 'repo')
            self.assertEqual(config['sample']['selection_sha256'], selection)
            with self.assertRaises(stage.ParseFailure):
                stage.read_sample(sid, 'other', 'repo')
            (path / 'manifest.json').write_bytes(raw + b' ')
            with self.assertRaises(stage.ParseFailure):
                stage.read_sample(sid, 'snap', 'repo')

    def test_terminal_failure_only_after_budget_or_permanent_error(self):
        with patch.object(pipeline, 'BuildCatalog') as catalog:
            failure = dict(status='FAILED', execution_id='E', error_ref='ref', error_code='code',
                           retryable=True, attempt_no=2)
            pipeline._check_parse_failure(failure)
            catalog.assert_not_called()
            for changes in ({'attempt_no': 3}, {'retryable': False}):
                with self.assertRaises(pipeline.ParseExecutionFailed):
                    pipeline._check_parse_failure({**failure, **changes})
            self.assertEqual(catalog.return_value.fail.call_count, 2)
        self.assertTrue(stage.classify_exception(TimeoutError())['retryable'])
        self.assertFalse(stage.classify_exception(stage.ParseFailure('INVALID_SAMPLE_IDS'))['retryable'])

    def test_recover_completed_attempt_without_spark(self):
        ops = MemoryStore()
        bid, eid, rid, aid = 'a' * 64, str(uuid4()), str(uuid4()), str(uuid4())
        prefix = f's3://silver/builds/{bid}/executions/{eid}/'
        build = dict(silver_build_id=bid, execution_id=eid, snapshot_id='snap', input_fingerprint='b' * 64,
                     spark_image='image', spark_version='4.1.1')
        prepared = publish(ops, 'build-request.json', {
            **build, 'output_prefix': prefix, 'silver_bucket': 'silver', 'code': {},
            'dependencies': {'lxml': '6.2.1'},
            'config': {'parse_documents': stage.settings({'parse_mode': 'full'}, 'snap', 'repo')},
        })
        build_ref = dict(build_request_ref=prepared['ref'], build_request_sha256=prepared['sha256'])
        rec = f'silver-reconcile-documents/{bid}/{eid}/{rid}'
        upstream = dict(stage_attempt_id=rid, request_ref=ops.uri(rec + '/request.json'), request_sha256='c' * 64)
        checkpoint = publish(ops, rec + '/completion.json', {
            **build, **build_ref, **upstream, 'record_version': 1, 'stage': 'RECONCILE_DOCUMENTS',
            'status': 'SUCCEEDED', 'outputs': {'documents': dataset(prefix + f'reconcile-documents/{rid}/documents/')},
        })
        upstream.update(status='SUCCEEDED', checkpoint_ref=checkpoint['ref'], checkpoint_sha256=checkpoint['sha256'])
        pointer = {**build_ref, 'silver_build_id': bid, 'execution_id': eid, 'stage_attempt_id': str(uuid4()),
                   'reconcile_stage_attempt_id': rid, 'reconcile_completion_ref': checkpoint['ref'],
                   'reconcile_completion_sha256': checkpoint['sha256'], 'reconcile_request_ref': upstream['request_ref'],
                   'reconcile_request_sha256': upstream['request_sha256']}
        root = stage.output_root(bid, eid) + '/' + aid
        attempt = dict(status='RUNNING', stage_attempt_id=aid, attempt_no=1, output_prefix=ops.uri(root + '/'),
                       request_ref=None, request_sha256=None)
        catalog = Mock()
        catalog.get_latest_attempt.side_effect = lambda _, name: upstream if name == 'RECONCILE_DOCUMENTS' else attempt
        catalog.get_or_start_attempt.return_value = attempt
        catalog.record_request.side_effect = lambda _, **values: attempt.update(values)

        def commit(_, **values):
            attempt.update(status='SUCCEEDED', **values)
            raise ConnectionError('lost reply after commit')

        def container(prepared, store, env):
            ref = prepared['parse_request_ref']
            request, digest = stage.load_request(store, ref)
            identity = container_identity(request, ref, digest, job_path=stage.JOB_PATH, prefix=stage.CONTAINER_PREFIX)
            receipt = {**identity, 'container_id': 'container'}
            outcome = {**receipt, 'container_state': 'exited', 'exit_code': 0}
            publish(store, root + '/container.json', receipt)
            publish(store, root + '/container-result.json', outcome)
            outputs = {name: dataset(request['data_output_prefix'] + name + '/') for name in stage.DATASETS}
            for item in outputs.values():
                item['files'][0]['ref'] = item['prefix'] + 'shard_id=0/part.parquet'
            publish(store, root + '/report.json', {
                **stage.report_identity(request, digest), 'config': request['config'], 'status': 'SUCCEEDED',
                'counts': dict(selected=1, parsed=1, failed=0, skipped=0), 'error_counts': {}, 'outputs': outputs,
            })
            return outcome

        catalog.mark_succeeded.side_effect = commit
        with (patch.object(pipeline, 'context_for', return_value=(None, RequestStore(ops), {})),
              patch.object(pipeline, 'StageAttemptCatalog', return_value=catalog),
              patch.object(pipeline, 'run_parse_container', side_effect=container) as runner,
              patch.object(stage, 'verify_dataset_bytes')):
            with self.assertRaises(ConnectionError):
                pipeline.run_parse_documents(pointer, {})
            result = pipeline.run_parse_documents(pointer, {})
            self.assertEqual(result['parse_completion_ref'], ops.uri(root + '/completion.json'))
            self.assertEqual(result['stage_attempt_id'], aid)
            runner.assert_called_once()
