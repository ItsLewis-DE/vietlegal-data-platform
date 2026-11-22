"""Structured profile failures and a conservative retry policy."""

from botocore import exceptions as s3_errors


RETRYABLE_CODES = frozenset({
    'PROFILE_IO_TIMEOUT', 'PROFILE_CONNECTION_ERROR',
    'PROFILE_STORAGE_THROTTLED', 'PROFILE_STORAGE_UNAVAILABLE',
})
BLOCKING_CODES = frozenset({'SCHEMA_MISSING', 'INVALID_UTF8', 'ROW_COUNT_MISMATCH'})


class ProfileFailure(RuntimeError):
    """Carry a profile error code without parsing exception messages."""

    def __init__(self, error_code, *, config=None, blocking_errors=None):
        super().__init__(error_code)
        self.error_code = error_code
        self.config = config
        self.blocking_errors = blocking_errors or []


def classify_failure(error_code):
    """Only explicitly recognized temporary errors may consume another attempt."""
    return {'error_code': error_code, 'retryable': error_code in RETRYABLE_CODES}


def classify_exception(error):
    """Recognize typed Python/S3/Java causes; leave unfamiliar failures for review."""
    if isinstance(error, ProfileFailure):
        return classify_failure(error.error_code)
    cause = error
    seen = set()
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if isinstance(cause, (TimeoutError, s3_errors.ConnectTimeoutError, s3_errors.ReadTimeoutError)):
            return classify_failure('PROFILE_IO_TIMEOUT')
        if isinstance(cause, (ConnectionError, s3_errors.EndpointConnectionError,
                              s3_errors.ConnectionClosedError)):
            return classify_failure('PROFILE_CONNECTION_ERROR')
        if isinstance(cause, s3_errors.ClientError):
            code = cause.response.get('Error', {}).get('Code')
            if code in {'RequestTimeout', 'RequestTimeoutException'}:
                return classify_failure('PROFILE_IO_TIMEOUT')
            if code in {'SlowDown', 'Throttling', 'ThrottlingException'}:
                return classify_failure('PROFILE_STORAGE_THROTTLED')
            if code in {'InternalError', 'InternalFailure', 'ServiceUnavailable'}:
                return classify_failure('PROFILE_STORAGE_UNAVAILABLE')
        # Spark commonly wraps S3 IO failures in Py4JJavaError. Match class names,
        # not free-form messages, and tolerate a JVM that can no longer be reached.
        java_error = getattr(cause, 'java_exception', None)
        try:
            for _ in range(10):
                if java_error is None:
                    break
                name = java_error.getClass().getName()
                if name in {'java.net.SocketTimeoutException',
                            'org.apache.http.conn.ConnectTimeoutException'}:
                    return classify_failure('PROFILE_IO_TIMEOUT')
                if name in {'java.net.ConnectException',
                            'org.apache.http.conn.HttpHostConnectException'}:
                    return classify_failure('PROFILE_CONNECTION_ERROR')
                java_error = java_error.getCause()
        except Exception:
            pass
        cause = cause.__cause__
    return classify_failure('SOURCE_PROFILE_UNKNOWN_ERROR')
