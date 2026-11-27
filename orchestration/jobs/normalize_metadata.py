"""Spark entry point for one metadata normalization attempt."""
import argparse
import hashlib
import os
from pathlib import Path

from bronze.storage import Storage
from silver.jobs.normalize_metadata import normalize_metadata
from silver.normalize import NormalizeFailure
from silver.normalize_report import (
    TEMPORARY_IO_EXIT, classify_exception, load_metadata_input, load_request, report_identity,
)
from silver.profile_report import ops_store, publish


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--request-ref', required=True)
    parser.add_argument('--execution-id', required=True)
    parser.add_argument('--stage-attempt-id', required=True)
    args = parser.parse_args()
    store = ops_store()
    try:
        request, digest = load_request(store, args.request_ref)
    except Exception as error:
        if classify_exception(error)['retryable']:
            raise SystemExit(TEMPORARY_IO_EXIT) from error
        raise
    if args.execution_id != request['execution_id'] or args.stage_attempt_id != request['stage_attempt_id']:
        raise ValueError('Normalize command does not match the request')

    root = request['output_key']
    identity = report_identity(request, digest)
    spark = None
    try:
        if request['metadata_input'] != load_metadata_input(store, request):
            raise NormalizeFailure('NORMALIZE_METADATA_LINEAGE_INPUT_MISMATCH')
        app = Path(os.environ['RAG_APP_ROOT'])
        for entry in ('normalize', 'normalize_job', 'normalize_io', 'normalize_entrypoint'):
            code = request['code'][entry]
            if hashlib.sha256((app / code['path']).read_bytes()).hexdigest() != code['sha256']:
                raise NormalizeFailure('NORMALIZE_METADATA_CODE_MISMATCH')

        from pyspark.sql import SparkSession
        endpoint = os.environ['MINIO_ENDPOINT']
        spark = (SparkSession.builder.appName(f"silver-normalize-{args.stage_attempt_id}")
                 .config('spark.hadoop.fs.s3a.endpoint', endpoint)
                 .config('spark.hadoop.fs.s3a.connection.ssl.enabled', str(endpoint.startswith('https://')).lower())
                 .config('spark.hadoop.fs.s3a.endpoint.region', os.getenv('AWS_DEFAULT_REGION', 'us-east-1'))
                 .config('spark.sql.files.ignoreCorruptFiles', 'false')
                 .config('spark.sql.files.ignoreMissingFiles', 'false')
                 .config('spark.sql.parquet.aggregatePushdown', 'false')
                 .config('spark.sql.parquet.datetimeRebaseModeInWrite', 'CORRECTED').getOrCreate())
        if spark.version != request['spark_version']:
            raise NormalizeFailure('NORMALIZE_METADATA_SPARK_VERSION_MISMATCH')
        output = Storage(store.client, bucket=request['silver_bucket'])
        metrics = normalize_metadata(spark, request, output)
        publish(store, root + '/report.json', {
            **identity, 'status': 'SUCCEEDED', 'config': request['config'], **metrics,
        })
    except Exception as error:
        classification = classify_exception(error)
        try:
            publish(store, root + '/failure.json', {
                **identity, 'status': 'FAILED', **classification, 'exception_type': type(error).__name__,
            })
        except Exception as evidence_error:
            if classification['retryable'] and classify_exception(evidence_error)['retryable']:
                raise SystemExit(TEMPORARY_IO_EXIT) from evidence_error
            raise
        raise
    finally:
        if spark is not None:
            spark.stop()


if __name__ == '__main__':
    main()
