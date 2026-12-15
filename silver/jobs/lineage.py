"""Read all selected source objects and write occurrence-preserving lineage datasets."""
from __future__ import annotations

import hashlib
import re
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from bronze.storage import Storage
from silver.lineage import CONFIG_KEYS, LineageFailure, attach_locator, content_hash, row_hash_expression

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def dataset_evidence(store: Storage, ref: str, df: DataFrame, row_count: int, *,
                     sharded: bool = False) -> dict:
    """LIST only the attempt's output, never use prefix discovery to select inputs."""
    parts = urlsplit(ref)
    prefix = parts.path.removeprefix('/')
    files = []
    for page in store.client.get_paginator('list_objects_v2').paginate(Bucket=store.bucket, Prefix=prefix):
        for item in page.get('Contents', []):
            relative = item['Key'].removeprefix(prefix)
            if sharded:
                if not re.fullmatch(r'shard_id=[0-9]+/[^/]+\.parquet', relative):
                    continue
            elif not relative.endswith('.parquet') or '/' in relative:
                continue
            digest, size = hashlib.sha256(), 0
            for chunk in store.iter_bytes(item['Key']):
                digest.update(chunk)
                size += len(chunk)
            if size != item['Size']:
                raise LineageFailure('LINEAGE_OUTPUT_SIZE_MISMATCH')
            files.append({'ref': store.uri(item['Key']), 'size_bytes': size, 'sha256': digest.hexdigest()})
    if not files:
        raise LineageFailure('LINEAGE_OUTPUT_MISSING')
    schema = df.schema.jsonValue()
    return {'prefix': ref, 'row_count': row_count, 'schema': schema, 'schema_sha256': content_hash(schema),
            'files': sorted(files, key=lambda item: item['ref'])}


def lineage_config(spark: SparkSession, name: str, request: dict, store: Storage) -> dict:
    from pyspark.sql import functions as F
    item = request['inputs'][name][0]
    df = spark.read.option('ignoreCorruptFiles', 'false').option('ignoreMissingFiles', 'false').parquet(
        item['ref'].replace('s3://', 's3a://', 1))
    enriched = attach_locator(df, item, snapshot_id=request['snapshot_id'],
                                bronze_run_id=request['bronze_run_id'])
    count = df.count()
    expected = item.get('source_reported_num_rows')
    if expected is not None and count != expected:
        raise LineageFailure('LINEAGE_SOURCE_COUNT_MISMATCH')

    rows_ref = request['data_output_prefix'] + f'rows/{name}/'
    # Attempt UUIDs isolate partial outputs. Never overwrite a previous attempt.
    enriched.write.mode('errorifexists').parquet(rows_ref.replace('s3://', 's3a://', 1))
    stored = spark.read.parquet(rows_ref.replace('s3://', 's3a://', 1))
    output_count = stored.count() #Kiểm tra dữ liệu sau khi ghi
    if output_count != count:
        raise LineageFailure('LINEAGE_ROW_COUNT_MISMATCH')
    actual_hash = row_hash_expression(stored.drop('source_locator'))
    if stored.where(~actual_hash.eqNullSafe(F.col('source_locator.row_hash'))).limit(1).count():
        raise LineageFailure('LINEAGE_ROW_HASH_MISMATCH')

    occurrences = stored.groupBy('source_locator').agg(F.count('*').alias('occurrence_count'))
    occurrence_ref = request['data_output_prefix'] + f'occurrences/{name}/'
    occurrences.write.mode('errorifexists').parquet(occurrence_ref.replace('s3://', 's3a://', 1))
    saved_occurrences = spark.read.parquet(occurrence_ref.replace('s3://', 's3a://', 1))
    totals = saved_occurrences.agg(F.count('*').alias('groups'),
                                  F.sum('occurrence_count').alias('rows')).first()
    groups, occurrence_sum = totals['groups'], totals['rows'] or 0
    if occurrence_sum != count:
        raise LineageFailure('LINEAGE_OCCURRENCE_COUNT_MISMATCH')
    # Compare the written occurrence inventory with its derivation, not just sums.
    if (saved_occurrences.exceptAll(occurrences).limit(1).count()
            or occurrences.exceptAll(saved_occurrences).limit(1).count()):
        raise LineageFailure('LINEAGE_OCCURRENCE_CONTENT_MISMATCH')
    return {
        'source_rows': count, 'output_rows': output_count, 'locator_groups': groups,
        'occurrence_sum': occurrence_sum, 'duplicate_occurrences': count - groups,
        'rows': dataset_evidence(store, rows_ref, stored, output_count),
        'occurrences': dataset_evidence(store, occurrence_ref, saved_occurrences, groups),
    }


def lineage_all(spark: SparkSession, request: dict, output_store: Storage) -> dict:
    return {name: lineage_config(spark, name, request, output_store) for name in CONFIG_KEYS}
