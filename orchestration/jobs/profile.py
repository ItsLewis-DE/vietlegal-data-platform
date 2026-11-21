"""spark-submit entry point. Publishes stage reports, never a Silver manifest."""
import argparse
import hashlib
import json
import os
from pathlib import Path

from silver.jobs.profile import profile_all, now, settings
from silver.profile_report import load_request, ops_store, publish


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--request-ref', required=True)
    parser.add_argument('--execution-id', required=True)
    parser.add_argument('--stage-attempt-id')
    args = parser.parse_args()
    store = ops_store() #Khởi tao class Storage ops
    request, digest = load_request(store, args.request_ref)
    if args.execution_id != request['execution_id']:
        raise ValueError('Execution ID does not match request')
    if args.stage_attempt_id != request.get('stage_attempt_id'):
        raise ValueError('Stage attempt ID does not match request')
    attempt_identity = {}
    if args.stage_attempt_id is not None:
        attempt_identity['stage_attempt_id'] = args.stage_attempt_id
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName(f"silver-profile-{args.stage_attempt_id or args.execution_id}")
             .config('spark.hadoop.fs.s3a.endpoint', os.environ['MINIO_ENDPOINT'])
             .config('spark.hadoop.fs.s3a.connection.ssl.enabled',
                     str(os.environ['MINIO_ENDPOINT'].startswith('https://')).lower())
             .config('spark.hadoop.fs.s3a.endpoint.region', os.getenv('AWS_DEFAULT_REGION', 'us-east-1'))
             .config('spark.sql.files.ignoreCorruptFiles', 'false')
             .config('spark.sql.files.ignoreMissingFiles', 'false')
             .config('spark.sql.parquet.aggregatePushdown', 'false').getOrCreate())
    try:
        if spark.version != request['spark_version']:
            raise ValueError('Spark version does not match request')
        request['request_sha256'] = digest
        reports = profile_all(spark, request, lambda name, report: publish(
            store, request['output_key'] + f'/{name}.json', {**report, **attempt_identity}))
        summary = {key: request[key] for key in (
            'silver_build_id', 'execution_id', 'input_fingerprint', 'request_sha256')}
        summary.update(attempt_identity)
        summary.update(stage='SOURCE_PROFILE', status='SUCCEEDED', reports=reports, finished_at=now())
        publish(store, request['output_key'] + '/summary.json', summary)
        print(json.dumps({'profile_status': 'SUCCEEDED', 'execution_id': args.execution_id}))
    except Exception:
        publish(store, request['output_key'] + '/failure.json', {
            **attempt_identity,
            'stage': 'SOURCE_PROFILE', 'status': 'FAILED', 'error_code': 'SOURCE_PROFILE_FAILED',
            'execution_id': args.execution_id, 'request_sha256': digest,
        })
        raise
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
