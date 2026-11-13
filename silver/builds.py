"""Transactional build/execution history, without identity, reuse or transforms.

Callers supply identities and verified input references (P1-05/P1-06). The
execution_key must be stable when redelivering the same request and different
for a genuine retry. A RUNNING execution is never automatically taken over:
the orchestrator must establish that the old worker stopped before failing it.
"""

from dataclasses import asdict, dataclass
import re
from typing import Callable
from uuid import uuid4

from silver.db import transaction


class BuildConflict(ValueError):
    """Identity, provenance, request key or terminal result conflicts."""


class InvalidTransition(ValueError):
    """The requested state change is not allowed."""


@dataclass(frozen=True)
class BuildSpec:
    silver_build_id: str
    snapshot_id: str
    transform_spec_hash: str
    selection_hash: str
    input_fingerprint: str


@dataclass(frozen=True)
class ExecutionInput:
    execution_key: str
    bronze_run_id: str
    file_checks_ref: str
    file_checks_sha256: str
    plan_ref: str
    plan_sha256: str
    source_lock_sha256: str
    verification_report_ref: str
    verification_report_sha256: str
    airflow_dag_run_id: str | None = None
    output_prefix: str | None = None


_PROVENANCE = (
    'bronze_run_id', 'file_checks_ref', 'file_checks_sha256',
    'plan_ref', 'plan_sha256', 'source_lock_sha256',
)


def _validate(values: dict, optional=()) -> None:
    for key, value in values.items():
        if key in optional and value is None:
            continue
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f'{key} must be a nonempty string')
        if (key.endswith(('_hash', '_sha256')) or key == 'input_fingerprint') and not re.fullmatch('[0-9a-f]{64}', value):
            raise ValueError(f'{key} must be a lowercase SHA-256 hex digest')


def _require_same(row, values):
    if any(row[key] != value for key, value in values.items()):
        raise BuildConflict('Existing identity, provenance or request differs')


class BuildCatalog:
    """Small interface over the two P1-04 tables.

    Each method owns a connection/transaction from the injected factory.
    Methods return row dictionaries with PostgreSQL timestamptz values.
    This is a history module, not a scheduler or distributed job lease.
    """

    def __init__(self, connect: Callable):
        self._connect = connect

    def get_build(self, silver_build_id: str) -> dict | None:
        with transaction(self._connect) as cursor:
            cursor.execute('SELECT * FROM catalog.silver_builds WHERE silver_build_id = %s', (silver_build_id,))
            return cursor.fetchone()

    def get_execution(self, execution_id: str) -> dict | None:
        with transaction(self._connect) as cursor:
            cursor.execute('SELECT * FROM catalog.transform_runs WHERE execution_id = %s', (execution_id,))
            return cursor.fetchone()

    def start(self, spec: BuildSpec, execution: ExecutionInput) -> dict:
        """Start a new build or retry a FAILED build with unchanged provenance.

        A repeated execution_key with identical arguments returns its original
        execution, even after it finished. SUCCEEDED builds require the future
        reuse path; RUNNING builds reject a second active execution.
        """
        identity, request = asdict(spec), asdict(execution)
        _validate(identity)
        _validate(request, optional=('airflow_dag_run_id', 'output_prefix'))
        values = {**identity, **request}
        with transaction(self._connect) as cursor:
            cursor.execute('''
                INSERT INTO catalog.silver_builds (
                    silver_build_id, snapshot_id, transform_spec_hash, selection_hash,
                    input_fingerprint, bronze_run_id, file_checks_ref, file_checks_sha256,
                    plan_ref, plan_sha256, source_lock_sha256, status
                ) VALUES (
                    %(silver_build_id)s, %(snapshot_id)s, %(transform_spec_hash)s, %(selection_hash)s,
                    %(input_fingerprint)s, %(bronze_run_id)s, %(file_checks_ref)s, %(file_checks_sha256)s,
                    %(plan_ref)s, %(plan_sha256)s, %(source_lock_sha256)s, 'RUNNING'
                ) ON CONFLICT DO NOTHING
            ''', values)
            cursor.execute('SELECT * FROM catalog.silver_builds WHERE silver_build_id = %s FOR UPDATE', (spec.silver_build_id,))
            build = cursor.fetchone()
            if build is None:
                raise BuildConflict('The snapshot/spec/selection already belongs to another build ID')
            _require_same(build, {**identity, **{key: request[key] for key in _PROVENANCE}})
            cursor.execute('SELECT * FROM catalog.transform_runs WHERE execution_key = %s', (execution.execution_key,))
            previous = cursor.fetchone()
            if previous is not None:
                _require_same(previous, {'silver_build_id': spec.silver_build_id, **request})
                return previous
            if build['status'] == 'SUCCEEDED':
                raise InvalidTransition('A successful build cannot be restarted; reuse belongs to P1-07')
            if build['status'] == 'RUNNING' and build['current_execution_id'] is not None:
                raise InvalidTransition('Build already has a running execution; no automatic takeover')
            execution_id = str(uuid4())
            cursor.execute('''
                INSERT INTO catalog.transform_runs (
                    execution_id, silver_build_id, execution_key, bronze_run_id,
                    file_checks_ref, file_checks_sha256, plan_ref, plan_sha256,
                    source_lock_sha256, verification_report_ref, verification_report_sha256,
                    airflow_dag_run_id, output_prefix, status
                ) VALUES (
                    %(execution_id)s, %(silver_build_id)s, %(execution_key)s, %(bronze_run_id)s,
                    %(file_checks_ref)s, %(file_checks_sha256)s, %(plan_ref)s, %(plan_sha256)s,
                    %(source_lock_sha256)s, %(verification_report_ref)s, %(verification_report_sha256)s,
                    %(airflow_dag_run_id)s, %(output_prefix)s, 'RUNNING'
                ) ON CONFLICT (execution_key) DO NOTHING RETURNING *
            ''', {**values, 'execution_id': execution_id})
            result = cursor.fetchone()
            if result is None:
                raise BuildConflict('Execution key was claimed by a different request')
            cursor.execute('''
                UPDATE catalog.silver_builds SET current_execution_id = %s, status = 'RUNNING',
                    finished_at = NULL, error_code = NULL, error_ref = NULL,
                    updated_at = CURRENT_TIMESTAMP WHERE silver_build_id = %s
            ''', (execution_id, spec.silver_build_id))
            return result

    @staticmethod
    def _lock_execution(cursor, execution_id):
        cursor.execute('SELECT silver_build_id FROM catalog.transform_runs WHERE execution_id = %s', (execution_id,))
        ref = cursor.fetchone()
        if ref is None:
            raise KeyError('Execution does not exist')
        # All writes acquire locks in build -> execution order.
        cursor.execute('SELECT * FROM catalog.silver_builds WHERE silver_build_id = %s FOR UPDATE', (ref['silver_build_id'],))
        build = cursor.fetchone()
        cursor.execute('SELECT * FROM catalog.transform_runs WHERE execution_id = %s FOR UPDATE', (execution_id,))
        return build, cursor.fetchone()

    @staticmethod
    def _require_active(build, execution):
        if (execution['status'] != 'RUNNING' or build['status'] != 'RUNNING'
                or str(build['current_execution_id']) != str(execution['execution_id'])):
            raise InvalidTransition('Only the current RUNNING execution may change this build')

    def fail(self, execution_id: str, *, error_code: str, error_ref: str | None = None) -> dict:
        """Record a category and sanitized evidence URI, never raw exception text."""
        result_values = {'error_code': error_code, 'error_ref': error_ref}
        _validate(result_values, optional=('error_ref',))
        with transaction(self._connect) as cursor:
            build, execution = self._lock_execution(cursor, execution_id)
            if execution['status'] == 'FAILED':
                _require_same(execution, result_values)
                return execution
            self._require_active(build, execution)
            cursor.execute('''
                UPDATE catalog.transform_runs SET status = 'FAILED', error_code = %s,
                    error_ref = %s, finished_at = CURRENT_TIMESTAMP
                WHERE execution_id = %s RETURNING *
            ''', (error_code, error_ref, execution_id))
            result = cursor.fetchone()
            cursor.execute('''
                UPDATE catalog.silver_builds SET status = 'FAILED', error_code = %s,
                    error_ref = %s, finished_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                WHERE silver_build_id = %s
            ''', (error_code, error_ref, build['silver_build_id']))
            return result

    def succeed(
        self, execution_id: str, *, manifest_ref: str, manifest_sha256: str,
        verify_manifest: Callable[[dict, str, str], bool], quality_report_ref: str | None = None,
    ) -> dict:
        """Record a published result only after the caller's verifier approves it.

        The verifier receives (build_row, manifest_ref, manifest_sha256). It must
        read/verify the manifest, its build identity, checks and referenced
        outputs and return True, or raise/return False. P1-04 does not define a
        production Silver manifest format or implement its publisher/verifier.
        Verification runs on repeated calls too; an exception rolls back SQL.
        A crash after publication but before this call can retry this same call.
        """
        outcome = {
            'silver_manifest_ref': manifest_ref, 'silver_manifest_sha256': manifest_sha256,
            'quality_report_ref': quality_report_ref,
        }
        _validate(outcome, optional=('quality_report_ref',))
        if not callable(verify_manifest):
            raise ValueError('A manifest/output verifier is required')
        with transaction(self._connect) as cursor:
            build, execution = self._lock_execution(cursor, execution_id)
            if execution['status'] == 'SUCCEEDED':
                _require_same(execution, outcome)
            else:
                self._require_active(build, execution)
            if verify_manifest(dict(build), manifest_ref, manifest_sha256) is not True:
                raise InvalidTransition('Manifest/output verification did not pass')
            if execution['status'] == 'SUCCEEDED':
                return execution
            cursor.execute('''
                UPDATE catalog.transform_runs SET status = 'SUCCEEDED', silver_manifest_ref = %s,
                    silver_manifest_sha256 = %s, quality_report_ref = %s, finished_at = CURRENT_TIMESTAMP
                WHERE execution_id = %s RETURNING *
            ''', (manifest_ref, manifest_sha256, quality_report_ref, execution_id))
            result = cursor.fetchone()
            cursor.execute('''
                UPDATE catalog.silver_builds SET status = 'SUCCEEDED', silver_manifest_ref = %s,
                    silver_manifest_sha256 = %s, quality_report_ref = %s,
                    finished_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                WHERE silver_build_id = %s
            ''', (manifest_ref, manifest_sha256, quality_report_ref, build['silver_build_id']))
            return result

    def set_projection(self, silver_build_id: str, status: str, *, error_ref: str | None = None) -> dict:
        """Record projection progress, without loading any business tables."""
        if status not in {'RUNNING', 'SUCCEEDED', 'FAILED'}:
            raise ValueError('Invalid projection status')
        if (status == 'FAILED') != (error_ref is not None):
            raise ValueError('A projection failure requires an error reference, other states forbid it')
        if error_ref is not None:
            _validate({'error_ref': error_ref})
        with transaction(self._connect) as cursor:
            cursor.execute('SELECT * FROM catalog.silver_builds WHERE silver_build_id = %s FOR UPDATE', (silver_build_id,))
            build = cursor.fetchone()
            if build is None:
                raise KeyError('Build does not exist')
            if build['status'] != 'SUCCEEDED':
                raise InvalidTransition('Projection requires a published build')
            previous = build['projection_status']
            if status == previous:
                _require_same(build, {'projection_error_ref': error_ref})
                return build
            allowed = {'PENDING': {'RUNNING'}, 'RUNNING': {'SUCCEEDED', 'FAILED'}, 'FAILED': {'RUNNING'}, 'SUCCEEDED': set()}
            if status not in allowed[previous]:
                raise InvalidTransition('Invalid projection transition')
            cursor.execute('''
                UPDATE catalog.silver_builds SET projection_status = %s, projection_error_ref = %s,
                    projection_updated_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                WHERE silver_build_id = %s RETURNING *
            ''', (status, error_ref, silver_build_id))
            return cursor.fetchone()
