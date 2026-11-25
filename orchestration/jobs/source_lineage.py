"""Independent Spark lineage job; publishes candidate datasets, not a Silver release."""
import argparse
import hashlib
import json
import os
from pathlib import Path

from bronze.storage import Storage
from silver.jobs.lineage import lineage_all
from silver.lineage import LineageFailure
from silver.lineage_report import classify_exception, load_request, verify_profile_gate
from silver.profile_report import ops_store, publish

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--request-ref', required=True)
    parser.add_argument('--execution-id', required=True)
    parser.add_argument('--stage-attempt-id', required=True)
    args = parser.parse_args()
    store = ops_store()
    request, digest = load_request(store, args.request_ref)
    if args.execution_id != request['execution_id'] or args.stage_attempt_id != request['stage_attempt_id']:
        raise ValueError('Lineage command does not match the request')
    identity = {key: request[key] for key in ('silver_build_id', 'execution_id', 'stage_attempt_id', 'input_fingerprint')}
    identity['request_sha256'] = digest
    spark = None
    try:
        from pyspark.sql import SparkSession
        spark = (SparkSession.builder.appName(f"silver-lineage-{args.stage_attempt_id}")
                 .config('spark.hadoop.fs.s3a.endpoint', os.environ['MINIO_ENDPOINT'])
                 .config('spark.hadoop.fs.s3a.connection.ssl.enabled',
                         str(os.environ['MINIO_ENDPOINT'].startswith('https://')).lower())
                 .config('spark.hadoop.fs.s3a.endpoint.region', os.getenv('AWS_DEFAULT_REGION', 'us-east-1'))
                 .config('spark.sql.files.ignoreCorruptFiles', 'false')
                 .config('spark.sql.files.ignoreMissingFiles', 'false')
                 .config('spark.sql.parquet.aggregatePushdown', 'false').getOrCreate())
        if spark.version != request['spark_version']:
            raise LineageFailure('LINEAGE_SPARK_VERSION_MISMATCH')
        output = Storage(store.client, bucket=request['silver_bucket'])
        configs = lineage_all(spark, request, output)
        publish(store, request['output_key'] + '/report.json', {
            **identity, 'stage': 'SOURCE_LINEAGE', 'status': 'SUCCEEDED',
            'inputs': request['inputs'], 'config': request['config'], 'configs': configs,
        })
        print(json.dumps({'lineage_status': 'SUCCEEDED', 'stage_attempt_id': args.stage_attempt_id}))
    except Exception as error:
        publish(store, request['output_key'] + '/failure.json', {
            **identity, 'stage': 'SOURCE_LINEAGE', 'status': 'FAILED',
            **classify_exception(error), 'exception_type': type(error).__name__,
        })
        raise
    finally:
        if spark is not None:
            spark.stop()


if __name__ == '__main__':
    main()
