"""Integration checks against an explicitly provided disposable PostgreSQL server."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import os
import hashlib
import json
from pathlib import Path
from threading import Barrier
import unittest
from uuid import uuid4

import psycopg2
from psycopg2 import sql

from silver.builds import BuildCatalog, BuildConflict, BuildSpec, ExecutionInput, InvalidTransition, ReuseUnavailable

from silver.lookup import lookup_build

ROOT = Path(__file__).resolve().parents[1]
DSN = os.getenv('CATALOG_TEST_DSN')


@unittest.skipUnless(DSN, 'Set CATALOG_TEST_DSN to an isolated PostgreSQL test server')
class ExecutionIdTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.name = 'p104_test_' + uuid4().hex
        admin = psycopg2.connect(DSN)
        admin.autocommit = True
        try:
            with admin.cursor() as cursor:
                cursor.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(cls.name)))
        finally:
            admin.close()
        cls.addClassCleanup(cls.drop_database)
        with cls.connect('postgres') as conn, conn.cursor() as cursor:
            cursor.execute('CREATE SCHEMA catalog AUTHORIZATION rag_silver')
        with cls.connect() as conn, conn.cursor() as cursor:
            cursor.execute((ROOT / 'sql/create_silver_build_history.sql').read_text())

    @classmethod
    def connect(cls, user='rag_silver'):
        return psycopg2.connect(DSN, dbname=cls.name, user=user)

    @classmethod
    def drop_database(cls):
        admin = psycopg2.connect(DSN)
        admin.autocommit = True
        try:
            with admin.cursor() as cursor:
                cursor.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(cls.name)))
        finally:
            admin.close()

    def setUp(self):
        with self.connect() as conn, conn.cursor() as cursor:
            cursor.execute('TRUNCATE catalog.transform_runs, catalog.silver_builds')
        self.catalog = BuildCatalog(self.connect)
        self.spec = BuildSpec('build-1', 'snapshot-1', 'a'*64, 'c'*64)
        self.run = ExecutionInput(str(uuid4()), 'bronze-1', 'checks', 'd'*64,
                                  'plan', 'e'*64, 'f'*64, 'report', '1'*64)

    @staticmethod
    def verify(build, ref, digest):
        return ref == 's3://silver/manifest' and digest == '2'*64

    def start(self, spec, execution, **kwargs):
        kwargs.setdefault('verify_manifest', self.verify)
        return self.catalog.start(spec, execution, **kwargs)['execution']

    def publish(self):
        self.start(self.spec, self.run)
        return self.catalog.succeed(
            self.run.execution_id, manifest_ref='s3://silver/manifest',
            manifest_sha256='2'*64, verify_manifest=self.verify,
        )

    def test_same_id_is_idempotent_after_failure_and_retry_uses_new_id(self):
        first = self.start(self.spec, self.run)
        self.assertEqual(self.start(self.spec, self.run), first)
        self.catalog.fail(first['execution_id'], error_code='READ_ERROR')
        self.assertEqual(self.start(self.spec, self.run)['status'], 'FAILED')
        retry = replace(self.run, execution_id=str(uuid4()), verification_report_ref='report-2')
        second = self.start(self.spec, retry)
        self.assertNotEqual(first['execution_id'], second['execution_id'])
        self.assertEqual(self.catalog.get_build('build-1')['current_execution_id'], second['execution_id'])

    def test_same_id_with_changed_request_is_rejected(self):
        self.start(self.spec, self.run)
        with self.assertRaises(BuildConflict):
            self.start(self.spec, replace(self.run, verification_report_ref='different'))

    def test_same_id_cannot_identify_different_build(self):
        self.start(self.spec, self.run)
        other = replace(self.spec, silver_build_id='build-2', transform_spec_hash='2'*64)
        with self.assertRaises(BuildConflict):
            self.start(other, self.run)
        self.assertIsNone(self.catalog.get_build('build-2'))

    def test_invalid_uuid_and_normalized_uuid(self):
        with self.assertRaises(ValueError):
            self.start(self.spec, replace(self.run, execution_id='not-uuid'))
        row = self.start(self.spec, replace(self.run, execution_id=self.run.execution_id.upper()))
        self.assertEqual(row['execution_id'], self.run.execution_id)
        self.assertEqual(self.start(self.spec, self.run), row)

    def test_concurrent_redelivery_returns_one_execution(self):
        barrier = Barrier(2)
        def invoke(_):
            barrier.wait(timeout=5)
            return self.start(self.spec, self.run)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = list(pool.map(invoke, range(2)))
        self.assertEqual(first['execution_id'], second['execution_id'])
        with self.connect() as conn, conn.cursor() as cursor:
            cursor.execute('SELECT count(*) FROM catalog.transform_runs')
            self.assertEqual(cursor.fetchone()[0], 1)

    def test_running_build_rejects_different_execution(self):
        self.start(self.spec, self.run)
        with self.assertRaises(InvalidTransition):
            self.start(self.spec, replace(self.run, execution_id=str(uuid4())))

    def test_successful_execution_redelivery_and_missing_verifier(self):
        self.start(self.spec, self.run)
        outcome = dict(manifest_ref='s3://silver/manifest', manifest_sha256='2'*64,
                       verify_manifest=lambda build, ref, digest: (
                           build['silver_build_id'] == 'build-1'
                           and ref == 's3://silver/manifest' and digest == '2'*64
                       ))
        finished = self.catalog.succeed(self.run.execution_id, **outcome)
        self.assertEqual(finished['status'], 'SUCCEEDED')
        self.assertEqual(self.start(self.spec, self.run), finished)
        with self.assertRaises(InvalidTransition):
            self.start(self.spec, replace(self.run, execution_id=str(uuid4())), verify_manifest=None)

    def test_reuse_from_new_bronze_preserves_build_and_records_new_provenance(self):
        self.publish()
        before = self.catalog.get_build(self.spec.silver_build_id)
        new_run = replace(self.run, execution_id=str(uuid4()), bronze_run_id='bronze-2',
                          file_checks_ref='new-checks', plan_ref='new-plan', plan_sha256='3'*64)
        reused = self.catalog.start(self.spec, new_run, verify_manifest=self.verify)
        self.assertEqual(reused['decision'], 'REUSE')
        row = reused['execution']
        self.assertEqual(row['status'], 'REUSED')
        self.assertEqual(row['bronze_run_id'], 'bronze-2')
        self.assertEqual(row['plan_ref'], 'new-plan')
        self.assertEqual(row['silver_manifest_ref'], before['silver_manifest_ref'])
        self.assertIsNotNone(row['finished_at'])
        self.assertEqual(self.catalog.get_build(self.spec.silver_build_id), before)
        repeated = self.catalog.start(self.spec, new_run, verify_manifest=self.verify)
        self.assertEqual(repeated['decision'], 'EXISTING')
        self.assertEqual(repeated['execution'], row)
        with self.assertRaises(BuildConflict):
            self.start(self.spec, replace(new_run, bronze_run_id='bronze-3'))
        with self.assertRaises(ReuseUnavailable):
            self.start(self.spec, new_run, verify_manifest=lambda *args: False)

    def test_reuse_invalid_output_rolls_back_and_sanitizes_backend_error(self):
        self.publish()
        new_run = replace(self.run, execution_id=str(uuid4()), bronze_run_id='bronze-2')
        before = self.catalog.get_build(self.spec.silver_build_id)
        with self.assertRaises(ReuseUnavailable) as caught:
            self.start(self.spec, new_run, verify_manifest=lambda *args: False)
        self.assertEqual(caught.exception.error_code, 'SILVER_OUTPUT_INVALID')
        self.assertIsNone(self.catalog.get_execution(new_run.execution_id))
        self.assertEqual(self.catalog.get_build(self.spec.silver_build_id), before)
        def backend_error(*args):
            raise RuntimeError('secret-token-in-backend-url')
        with self.assertRaises(ReuseUnavailable) as caught:
            self.start(self.spec, new_run, verify_manifest=backend_error)
        self.assertNotIn('secret-token', str(caught.exception))
        self.assertEqual(caught.exception.error_code, 'SILVER_VERIFICATION_ERROR')

    def test_attempt_budget_and_existing_failure(self):
        first = self.catalog.start(self.spec, self.run, max_attempts=2)
        self.assertEqual(first['decision'], 'BUILD')
        self.catalog.fail(self.run.execution_id, error_code='READ_ERROR')
        retry = replace(self.run, execution_id=str(uuid4()))
        second = self.catalog.start(self.spec, retry, max_attempts=2)
        self.assertEqual(second['decision'], 'RETRY')
        self.catalog.fail(retry.execution_id, error_code='READ_ERROR')
        with self.assertRaises(InvalidTransition):
            self.start(self.spec, replace(self.run, execution_id=str(uuid4())), max_attempts=2)
        repeated = self.catalog.start(self.spec, retry, max_attempts=2)
        self.assertEqual(repeated['decision'], 'EXISTING')
        self.assertEqual(repeated['execution']['status'], 'FAILED')

    def test_failed_retry_requires_original_provenance(self):
        self.start(self.spec, self.run)
        self.catalog.fail(self.run.execution_id, error_code='READ_ERROR')
        with self.assertRaises(BuildConflict):
            self.start(self.spec, replace(self.run, execution_id=str(uuid4()), bronze_run_id='other'))

    def test_fingerprint_only_compared_within_same_build(self):
        self.start(self.spec, self.run)
        with self.assertRaises(BuildConflict):
            self.start(replace(self.spec, input_fingerprint='4'*64), self.run)
        other = replace(self.spec, silver_build_id='build-2', transform_spec_hash='5'*64,
                        input_fingerprint='4'*64)
        result = self.catalog.start(other, replace(self.run, execution_id=str(uuid4())))
        self.assertEqual(result['decision'], 'BUILD')

    def test_concurrent_reuse_is_idempotent_and_keeps_current_execution(self):
        self.publish()
        barrier = Barrier(2)
        new_run = replace(self.run, execution_id=str(uuid4()), bronze_run_id='bronze-2')
        def invoke(_):
            barrier.wait(timeout=5)
            return self.catalog.start(self.spec, new_run, verify_manifest=self.verify)
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(invoke, range(2)))
        self.assertEqual({r['decision'] for r in results}, {'REUSE', 'EXISTING'})
        self.assertEqual(results[0]['execution'], results[1]['execution'])
        build = self.catalog.get_build(self.spec.silver_build_id)
        self.assertEqual(str(build['current_execution_id']), self.run.execution_id)

    def test_global_execution_id_race_rolls_back_losing_build(self):
        # Synchronize both transactions immediately before their execution INSERT.
        from contextlib import contextmanager
        from unittest.mock import patch
        from silver.db import transaction as real_transaction
        barrier = Barrier(2)
        @contextmanager
        def simultaneous(connect):
            with real_transaction(connect) as cursor:
                class Proxy:
                    def execute(self, query, args=None):
                        if 'INSERT INTO catalog.transform_runs' in query:
                            barrier.wait(timeout=5)
                        return cursor.execute(query, args)
                    def fetchone(self):
                        return cursor.fetchone()
                yield Proxy()
        other = replace(self.spec, silver_build_id='build-2', transform_spec_hash='6'*64)
        def invoke(spec):
            try:
                return self.catalog.start(spec, self.run)
            except BuildConflict:
                return None
        with patch('silver.builds.transaction', simultaneous):
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(invoke, [self.spec, other]))
        self.assertEqual(sum(r is not None for r in results), 1)
        with self.connect() as conn, conn.cursor() as cursor:
            cursor.execute('SELECT count(*) FROM catalog.silver_builds')
            self.assertEqual(cursor.fetchone()[0], 1)

    def test_lookup_reads_only_json_and_hashes_original_evidence(self):
        from dataclasses import asdict
        from unittest.mock import Mock
        file = dict(config='default', split='train', source_path='train.parquet',
                    actual_size_bytes=100, actual_sha256='1'*64)
        plan = dict(run_id='bronze-1', repo_type='dataset', repo_id='repo',
                    source_revision='commit', scope='all', files=[file])
        summary = dict(status='VERIFIED', run_id='bronze-1', source_revision='commit',
                       plan_ref='s3://bronze/runs/bronze-1/ingestion-plan.json',
                       plan_sha256='2'*64, source_lock_sha256='3'*64, files=[file])
        report_ref='s3://bronze/runs/bronze-1/evidence/checks/new.json'
        checks_ref='s3://bronze/runs/bronze-1/evidence/file-checks.json'
        old = dict(summary, execution_id='old')
        report = json.dumps(summary, indent=4).encode()
        checks = json.dumps(old, indent=2).encode() + b'\n'
        read = Mock(side_effect={report_ref: report, checks_ref: checks}.__getitem__)
        catalog = Mock()
        catalog.start.return_value = {'decision': 'BUILD'}
        spec = dict(code_hashes={'parser': 'a'*64}, config={}, dependencies={'python': '3.11'})
        result = lookup_build(download_result=dict(summary, report_ref=report_ref),
                              source_plan=plan, transform_spec=spec, execution_id=self.run.execution_id,
                              catalog=catalog, read_bytes=read)
        self.assertEqual(result['decision'], 'BUILD')
        self.assertEqual(read.call_count, 2)
        execution = asdict(catalog.start.call_args.args[1])
        self.assertEqual(execution['file_checks_sha256'], hashlib.sha256(checks).hexdigest())
        self.assertEqual(execution['verification_report_sha256'], hashlib.sha256(report).hexdigest())
        self.assertNotEqual(execution['file_checks_sha256'], execution['verification_report_sha256'])
        read.reset_mock()
        with self.assertRaises(ValueError):
            lookup_build(download_result=dict(summary, status='FAILED', report_ref=report_ref),
                         source_plan=plan, transform_spec=spec, execution_id=self.run.execution_id,
                         catalog=catalog, read_bytes=read)
        read.assert_not_called()

    def test_lookup_to_catalog_reuses_between_two_bronze_runs(self):
        file = dict(config='default', split='train', source_path='train.parquet',
                    actual_size_bytes=100, actual_sha256='1'*64)
        transform = dict(code_hashes={'parser': 'a'*64}, config={}, dependencies={'python': '3.11'})
        evidence = {}
        def invoke(run_id, execution_id, status='VERIFIED'):
            plan = dict(run_id=run_id, repo_type='dataset', repo_id='repo',
                        source_revision='commit', scope='all', files=[file])
            root = f's3://bronze/runs/{run_id}'
            summary = dict(status=status, run_id=run_id, source_revision='commit',
                           plan_ref=root+'/ingestion-plan.json', plan_sha256='2'*64,
                           source_lock_sha256='3'*64, files=[file])
            report_ref = root+'/evidence/checks/check.json'
            raw = json.dumps(summary, indent=2).encode()
            evidence[root+'/evidence/file-checks.json'] = raw
            evidence[report_ref] = raw
            return lookup_build(
                download_result=dict(summary, report_ref=report_ref), source_plan=plan,
                transform_spec=transform, execution_id=execution_id, catalog=self.catalog,
                read_bytes=evidence.__getitem__, verify_manifest=self.verify,
            )
        first = invoke('bronze-1', self.run.execution_id)
        self.assertEqual(first['decision'], 'BUILD')
        self.catalog.succeed(self.run.execution_id, manifest_ref='s3://silver/manifest',
                             manifest_sha256='2'*64, verify_manifest=self.verify)
        before = self.catalog.get_build(first['execution']['silver_build_id'])
        second = invoke('bronze-2', str(uuid4()))
        self.assertEqual(second['decision'], 'REUSE')
        self.assertEqual(second['execution']['silver_build_id'], first['execution']['silver_build_id'])
        self.assertEqual(second['execution']['bronze_run_id'], 'bronze-2')
        self.assertEqual(self.catalog.get_build(before['silver_build_id']), before)
        self.assertNotEqual(first['execution']['output_prefix'], second['execution']['output_prefix'])
