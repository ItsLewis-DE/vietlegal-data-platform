"""Transactional history for attempts within a Silver build execution."""

from typing import Callable
from uuid import UUID, uuid4

from silver.builds import (
    BuildCatalog, InvalidTransition, _canonical_execution_id, _require_same, _validate,
)
from silver.db import transaction


class StageAttemptBudgetExhausted(InvalidTransition):
    """The stage has used all of its allocated attempts."""


class StageAttemptNotRetryable(InvalidTransition):
    """The latest attempt failed with a non-retryable error."""


class StageAttemptCatalog:
    """Allocate attempts and record durable request and outcome references.

    Callers publish requests and evidence and establish container outcomes.
    RUNNING means the catalog has allocated a slot, even before Spark starts.
    Each method owns its transaction and returns the saved row.
    The pipeline serializes catalog writes through a single worker.
    """

    def __init__(self, connect: Callable):
        self._connect = connect

    def get_latest_attempt(self, execution_id: str, stage: str) -> dict | None:
        """Read recovery evidence even after the parent execution has finished."""
        execution_id = _canonical_execution_id(execution_id)
        _validate({'stage': stage})
        with transaction(self._connect) as cursor:
            cursor.execute('''
                SELECT * FROM catalog.stage_attempts
                WHERE execution_id = %s AND stage = %s
                ORDER BY attempt_no DESC LIMIT 1
            ''', (execution_id, stage))
            return cursor.fetchone()

    def get_or_start_attempt(
        self, execution_id: str, stage: str, *, max_attempts: int, output_root: str,
    ) -> dict:
        """Return the current attempt or allocate the next allowed slot."""
        execution_id = _canonical_execution_id(execution_id)
        _validate({'stage': stage, 'output_root': output_root})
        output_root = output_root.rstrip('/')
        _validate({'output_root': output_root})
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError('max_attempts must be a positive integer')

        with transaction(self._connect) as cursor:
            cursor.execute('''
                SELECT * FROM catalog.stage_attempts
                WHERE execution_id = %s AND stage = %s
                ORDER BY attempt_no DESC LIMIT 1
            ''', (execution_id, stage))
            previous = cursor.fetchone()
            if previous is not None:
                _require_same(previous, {
                    'output_prefix': f"{output_root}/{previous['stage_attempt_id']}/",
                })
                if previous['status'] == 'SUCCEEDED':
                    return previous
            self._require_active_execution(cursor, execution_id)

            if previous is None:
                attempt_no = 1
            else:
                if previous['status'] == 'RUNNING':
                    return previous
                if not previous['retryable']:
                    raise StageAttemptNotRetryable('Latest stage attempt is not retryable')
                attempt_no = previous['attempt_no'] + 1
            if attempt_no > max_attempts:
                raise StageAttemptBudgetExhausted('Stage attempt budget exhausted')

            attempt_id = str(uuid4())
            cursor.execute('''
                INSERT INTO catalog.stage_attempts
                    (stage_attempt_id, execution_id, stage, attempt_no, status, output_prefix)
                VALUES (%s, %s, %s, %s, 'RUNNING', %s) RETURNING *
            ''', (attempt_id, execution_id, stage, attempt_no, f'{output_root}/{attempt_id}/'))
            return cursor.fetchone()

    @staticmethod
    def _read_attempt(cursor, attempt_id: str):
        _validate({'attempt_id': attempt_id})
        attempt_id = str(UUID(attempt_id))
        cursor.execute('''
            SELECT * FROM catalog.stage_attempts WHERE stage_attempt_id = %s
        ''', (attempt_id,))
        attempt = cursor.fetchone()
        if attempt is None:
            raise KeyError('Stage attempt does not exist')
        return attempt

    @staticmethod
    def _require_active_execution(cursor, execution_id):
        cursor.execute('''
            SELECT execution.execution_id, execution.status AS execution_status,
                   build.status AS build_status, build.current_execution_id
            FROM catalog.transform_runs AS execution
            JOIN catalog.silver_builds AS build USING (silver_build_id)
            WHERE execution.execution_id = %s
        ''', (execution_id,))
        parent = cursor.fetchone()
        if parent is None:
            raise KeyError('Execution does not exist')
        build = {'status': parent['build_status'],
                 'current_execution_id': parent['current_execution_id']}
        execution = {'status': parent['execution_status'],
                     'execution_id': parent['execution_id']}
        BuildCatalog._require_active(build, execution)

    def _require_running(self, cursor, attempt):
        if attempt['status'] != 'RUNNING':
            raise InvalidTransition('Only a RUNNING stage attempt can be updated')
        self._require_active_execution(cursor, attempt['execution_id'])

    #Gắn file request đã lưu trên Minio vào một attempt trong Postgres
    def record_request(self, attempt_id: str, *, request_ref: str, request_sha256: str) -> dict:
        """Bind the request once, allowing redelivery of the same reference."""
        request = {'request_ref': request_ref, 'request_sha256': request_sha256}
        _validate(request)
        with transaction(self._connect) as cursor:
            attempt = self._read_attempt(cursor, attempt_id)
            if attempt['request_ref'] is not None:
                _require_same(attempt, request)
                return attempt
            self._require_running(cursor, attempt)
            cursor.execute('''
                UPDATE catalog.stage_attempts SET request_ref = %s, request_sha256 = %s
                WHERE stage_attempt_id = %s RETURNING *
            ''', (request_ref, request_sha256, attempt['stage_attempt_id']))
            return cursor.fetchone()

    def mark_failed(
        self, attempt_id: str, *, error_code: str, error_ref: str, retryable: bool,
    ) -> dict:
        """Record a confirmed failure and its retry classification."""
        failure = {'error_code': error_code, 'error_ref': error_ref}
        _validate(failure)
        if type(retryable) is not bool:
            raise ValueError('retryable must be a boolean')
        with transaction(self._connect) as cursor:
            attempt = self._read_attempt(cursor, attempt_id)
            if attempt['status'] == 'FAILED':
                _require_same(attempt, {**failure, 'retryable': retryable})
                return attempt
            self._require_running(cursor, attempt)
            cursor.execute('''
                UPDATE catalog.stage_attempts
                SET status = 'FAILED', error_code = %s, error_ref = %s,
                    retryable = %s, finished_at = clock_timestamp()
                WHERE stage_attempt_id = %s RETURNING *
            ''', (error_code, error_ref, retryable, attempt['stage_attempt_id']))
            return cursor.fetchone()

    def mark_succeeded(
        self, attempt_id: str, *, checkpoint_ref: str, checkpoint_sha256: str,
    ) -> dict:
        """Record the published checkpoint for a completed stage attempt."""
        checkpoint = {'checkpoint_ref': checkpoint_ref, 'checkpoint_sha256': checkpoint_sha256}
        _validate(checkpoint)
        with transaction(self._connect) as cursor:
            attempt = self._read_attempt(cursor, attempt_id)
            if attempt['status'] == 'SUCCEEDED':
                _require_same(attempt, checkpoint)
                return attempt
            self._require_running(cursor, attempt)
            if attempt['request_ref'] is None:
                raise InvalidTransition('Record the stage request before marking success')
            cursor.execute('''
                UPDATE catalog.stage_attempts
                SET status = 'SUCCEEDED', checkpoint_ref = %s, checkpoint_sha256 = %s,
                    finished_at = clock_timestamp()
                WHERE stage_attempt_id = %s RETURNING *
            ''', (checkpoint_ref, checkpoint_sha256, attempt['stage_attempt_id']))
            return cursor.fetchone()
