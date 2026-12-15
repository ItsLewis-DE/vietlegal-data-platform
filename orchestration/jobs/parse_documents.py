"""Spark entry point for one document parsing attempt."""
import argparse
import hashlib
from importlib.metadata import version
import os
from pathlib import Path

from bronze.storage import Storage
from silver.jobs.parse import parse_documents
from silver.profile_report import ops_store, publish
from silver.parse_report import (
    CODE_PATHS, TEMPORARY_IO_EXIT, ParseFailure, classify_exception, load_inputs, load_request, report_identity,
)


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
    if (args.execution_id, args.stage_attempt_id) != (request['execution_id'], request['stage_attempt_id']):
        raise ValueError('Parse command does not match the request')

    root = request['output_key']
    identity = report_identity(request, digest)
    spark = None
    try:
        if request['inputs'] != load_inputs(store, request):
            raise ParseFailure('UPSTREAM_INPUT_MISMATCH')
        app = Path(os.environ['RAG_APP_ROOT'])
        for name, path in CODE_PATHS.items():
            if request['code'][name]['sha256'] != hashlib.sha256((app / path).read_bytes()).hexdigest():
                raise ParseFailure('CODE_MISMATCH')

        if version('lxml') != request['lxml_version']:
            raise ParseFailure('LXML_VERSION_MISMATCH')
        from pyspark.sql import SparkSession
        endpoint = os.environ['MINIO_ENDPOINT']
        spark = (SparkSession.builder.appName(f"silver-parse-{args.stage_attempt_id}")
                 .config('spark.hadoop.fs.s3a.endpoint', endpoint)
                 .config('spark.hadoop.fs.s3a.connection.ssl.enabled', str(endpoint.startswith('https://')).lower())
                 .config('spark.hadoop.fs.s3a.endpoint.region', os.getenv('AWS_DEFAULT_REGION', 'us-east-1'))
                 .config('spark.sql.files.ignoreCorruptFiles', 'false')
                 .config('spark.sql.files.ignoreMissingFiles', 'false')
                 .config('spark.sql.parquet.aggregatePushdown', 'false').getOrCreate())
        if spark.version != request['spark_version']:
            raise ParseFailure('SPARK_VERSION_MISMATCH')
        result = parse_documents(spark, request, Storage(store.client, bucket=request['silver_bucket']))
        publish(store, root + '/report.json', {
            **identity, 'status': 'SUCCEEDED', 'config': request['config'], **result,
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
