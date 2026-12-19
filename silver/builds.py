"""Transactional build/execution history with build, retry and verified reuse.

Callers supply identities and verified input references (P1-05/P1-06). The
execution_id must be supplied by the caller, stable on redelivery and different
for a genuine retry. A RUNNING execution is never automatically taken over:
the orchestrator must establish that the old worker stopped before failing it.
"""

from dataclasses import asdict, dataclass
import re
from typing import Callable, Mapping
from uuid import UUID

from silver.db import transaction


class BuildConflict(ValueError):
    """Identity, provenance, execution ID or terminal result conflicts."""


class InvalidTransition(ValueError):
    """The requested state change is not allowed."""


class ReuseUnavailable(InvalidTransition):
    """Structured failure for the caller to record as an incident/evidence."""

    def __init__(self, build: Mapping[str, object], error_code: str):
        self.error_code = error_code
        self.silver_build_id = build['silver_build_id']
        self.manifest_ref = build['silver_manifest_ref']
        super().__init__(f'{error_code}: cannot reuse Silver build {self.silver_build_id}')


@dataclass(frozen=True)
class BuildSpec:
    silver_build_id: str
    snapshot_id: str
    transform_spec_hash: str
    input_fingerprint: str


@dataclass(frozen=True)
class ExecutionInput:
    execution_id: str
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


#Kiểm tra giá trị đầu vào trước khi đưa vào postgres
def _validate(values: dict, optional=()) -> None:
    for key, value in values.items():
        if key in optional and value is None:
            continue
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f'{key} must be a nonempty string')
        if (key.endswith(('_hash', '_sha256')) or key == 'input_fingerprint') and not re.fullmatch('[0-9a-f]{64}', value):
            raise ValueError(f'{key} must be a lowercase SHA-256 hex digest')


def _require_same(row: Mapping[str, object], values: Mapping[str, object]) -> None:
    # psycopg2 may return UUID objects while requests carry canonical strings.
    if any((str(row[key]) if key == 'execution_id' else row[key]) != value
           for key, value in values.items()):
        raise BuildConflict('Existing identity, provenance or request differs')


def _canonical_execution_id(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError('execution_id must be a UUID string')
    try:
        return str(UUID(value))
    except ValueError as error:
        raise ValueError('execution_id must be a UUID string') from error


class BuildCatalog:
    """Small interface over the two P1-04 tables.

    Each method owns a connection/transaction from the injected factory.
    start() returns a decision and execution row; other methods return rows.
    Row timestamps are PostgreSQL timestamptz values.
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

    def start(
        self, spec: BuildSpec, execution: ExecutionInput, *,
        verify_manifest: Callable[[dict, str, str], bool] | None = None,
        max_attempts: int = 3,
    ) -> dict:
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError('max_attempts must be a positive integer')
        identity, request = asdict(spec), asdict(execution)
        _validate(identity)
        _validate(request, optional=('airflow_dag_run_id', 'output_prefix'))
        request['execution_id'] = _canonical_execution_id(execution.execution_id)
        values = {**identity, **request}
        execution_id = request['execution_id']
        with transaction(self._connect) as cursor:
            cursor.execute('''
                INSERT INTO catalog.silver_builds (
                    silver_build_id, snapshot_id, transform_spec_hash,
                    input_fingerprint, bronze_run_id, file_checks_ref, file_checks_sha256,
                    plan_ref, plan_sha256, source_lock_sha256, status
                ) VALUES (
                    %(silver_build_id)s, %(snapshot_id)s, %(transform_spec_hash)s,
                    %(input_fingerprint)s, %(bronze_run_id)s, %(file_checks_ref)s, %(file_checks_sha256)s,
                    %(plan_ref)s, %(plan_sha256)s, %(source_lock_sha256)s, 'RUNNING'
                ) ON CONFLICT DO NOTHING
            ''', values)
            cursor.execute('SELECT * FROM catalog.silver_builds WHERE silver_build_id = %s FOR UPDATE', (spec.silver_build_id,))
            build = cursor.fetchone()
            if build is None:
                raise BuildConflict('The snapshot/spec already belongs to another build ID')
            _require_same(build, identity) #Kiểm tra có giống silver_build_id hiện tại hay k
            cursor.execute('SELECT * FROM catalog.transform_runs WHERE execution_id = %s', (execution_id,))
            previous = cursor.fetchone()
            if previous is not None: #Cái này giúp kiểm tra khi đã ghi thành công xuống postgres nhưng airflow k nhận được kết quả
                _require_same(previous, {'silver_build_id': spec.silver_build_id, **request})
                if previous['status'] in {'SUCCEEDED', 'REUSED'}:
                    self._verify_reuse(build, verify_manifest)
                return {'decision': 'EXISTING', 'execution': previous}

            reused = build['status'] == 'SUCCEEDED'
            if reused:
                self._verify_reuse(build, verify_manifest)
                decision = 'REUSE'
            else:
                if build['status'] == 'RUNNING' and build['current_execution_id'] is not None:
                    raise InvalidTransition('Build already has a running execution; no automatic takeover')
                if build['status'] not in {'RUNNING', 'FAILED'}:
                    raise InvalidTransition('Build cannot start from its current status')
                cursor.execute('''
                    SELECT count(*) AS attempts FROM catalog.transform_runs
                    WHERE silver_build_id = %s
                ''', (spec.silver_build_id,))
                if cursor.fetchone()['attempts'] >= max_attempts:
                    raise InvalidTransition('Transform attempt budget exhausted')
                decision = 'RETRY' if build['status'] == 'FAILED' else 'BUILD'

            values.update(
                status='REUSED' if reused else 'RUNNING',
                silver_manifest_ref=build['silver_manifest_ref'] if reused else None,
                silver_manifest_sha256=build['silver_manifest_sha256'] if reused else None,
                quality_report_ref=build['quality_report_ref'] if reused else None,
            )
            cursor.execute('''
                INSERT INTO catalog.transform_runs (
                    execution_id, silver_build_id, bronze_run_id,
                    file_checks_ref, file_checks_sha256, plan_ref, plan_sha256,
                    source_lock_sha256, verification_report_ref, verification_report_sha256,
                    airflow_dag_run_id, output_prefix, status, finished_at,
                    silver_manifest_ref, silver_manifest_sha256, quality_report_ref
                ) VALUES (
                    %(execution_id)s, %(silver_build_id)s, %(bronze_run_id)s,
                    %(file_checks_ref)s, %(file_checks_sha256)s, %(plan_ref)s, %(plan_sha256)s,
                    %(source_lock_sha256)s, %(verification_report_ref)s, %(verification_report_sha256)s,
                    %(airflow_dag_run_id)s, %(output_prefix)s, %(status)s,
                    CASE WHEN %(status)s = 'REUSED' THEN CURRENT_TIMESTAMP ELSE NULL END,
                    %(silver_manifest_ref)s, %(silver_manifest_sha256)s, %(quality_report_ref)s
                ) ON CONFLICT (execution_id) DO NOTHING RETURNING *
            ''', values)
            result = cursor.fetchone()
            if result is None:
                # The build lock serializes requests for this build. A UUID
                # collision here belongs to another build: roll back our writes.
                raise BuildConflict('Execution ID was claimed by a different build')
            if not reused:
                cursor.execute('''
                    UPDATE catalog.silver_builds SET current_execution_id = %s, status = 'RUNNING',
                        finished_at = NULL, error_code = NULL, error_ref = NULL,
                        updated_at = CURRENT_TIMESTAMP WHERE silver_build_id = %s
                ''', (execution_id, spec.silver_build_id))
            return {'decision': decision, 'execution': result}

    @staticmethod
    def _verify_reuse(build: Mapping[str, object], verify_manifest: Callable | None) -> None:
        if not callable(verify_manifest):
            raise ReuseUnavailable(build, 'MANIFEST_VERIFIER_REQUIRED')
        if not build['silver_manifest_ref'] or not build['silver_manifest_sha256']:
            raise ReuseUnavailable(build, 'SILVER_MANIFEST_MISSING')
        try:
            valid = verify_manifest(
                dict(build), build['silver_manifest_ref'], build['silver_manifest_sha256'],
            )
        except Exception:
            # Do not expose a backend exception containing credentials or URLs.
            raise ReuseUnavailable(build, 'SILVER_VERIFICATION_ERROR') from None
        if valid is not True:
            raise ReuseUnavailable(build, 'SILVER_OUTPUT_INVALID')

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

        The verifier checks the manifest bytes and producing build identity.
        Each stage owns verification of the datasets listed in its checkpoint.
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

    def set_projection(
        self, silver_build_id: str, status: str, *, error_ref: str | None = None,
        load: Callable | None = None,
    ) -> dict:
        """Commit the loader's writes and SUCCEEDED together under the build lock."""
        if load is not None and status != 'SUCCEEDED':
            raise ValueError('Only a successful projection transaction may load data')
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
            if load is not None:
                load(cursor, build)
            cursor.execute('''
                UPDATE catalog.silver_builds SET projection_status = %s, projection_error_ref = %s,
                    projection_updated_at = clock_timestamp(), updated_at = clock_timestamp()
                WHERE silver_build_id = %s RETURNING *
            ''', (status, error_ref, silver_build_id))
            return cursor.fetchone()
