"""spark-submit entry point. Publishes stage reports, never a Silver manifest."""
import argparse
import hashlib
import json
import os
from pathlib import Path

from silver.jobs.profile import profile_all, now, settings
from silver.profile_report import load_request, ops_store, publish, verify_summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--request-ref', required=True)
    parser.add_argument('--execution-id', required=True)
    args = parser.parse_args()
    store = ops_store()
    request, digest = load_request(store, args.request_ref)
    if args.execution_id != request['execution_id']:
        raise ValueError('Execution ID does not match request')
    if store.read_optional(request['output_key'] + '/summary.json') is not None:
        verify_summary(store, request, digest)
        print(json.dumps({'profile_status': 'ALREADY_COMPLETE', 'execution_id': args.execution_id}))
        return
    # Code copied to both images must match the files catalog identity hashed.
    root = Path(os.environ['RAG_APP_ROOT'])
    for logical_name, item in request['profile_code'].items():
        path = root / item['path']
        if hashlib.sha256(path.read_bytes()).hexdigest() != item['sha256']:
            raise ValueError(f'Profile image code mismatch: {logical_name}')
    if request['config'] != settings(request['config']['max_concurrent_configs']):
        raise ValueError('Unsupported profile configuration')
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName(f"silver-profile-{args.execution_id}")
             .config('spark.scheduler.mode', 'FAIR')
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
            store, request['output_key'] + f'/{name}.json', report))
        summary = {key: request[key] for key in (
            'silver_build_id', 'execution_id', 'input_fingerprint', 'request_sha256')}
        summary.update(stage='SOURCE_PROFILE', status='SUCCEEDED', reports=reports, finished_at=now())
        publish(store, request['output_key'] + '/summary.json', summary)
        verify_summary(store, request, digest)
        print(json.dumps({'profile_status': 'SUCCEEDED', 'execution_id': args.execution_id}))
    except Exception:
        publish(store, request['output_key'] + '/failure.json', {
            'stage': 'SOURCE_PROFILE', 'status': 'FAILED', 'error_code': 'SOURCE_PROFILE_FAILED',
            'execution_id': args.execution_id, 'request_sha256': digest,
        })
        raise
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
