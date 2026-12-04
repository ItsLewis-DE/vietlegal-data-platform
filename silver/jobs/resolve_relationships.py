"""Resolve directed source relationships against the reconciled document catalog."""
from __future__ import annotations

from typing import TYPE_CHECKING

from bronze.storage import Storage
from silver.checks import check_occurrences, check_same_rows
from silver.jobs.lineage import dataset_evidence
from silver.lineage import CONFIG_KEYS, LineageFailure
from silver.normalize import id_status
from silver.relationship_report import DATASETS, RelationshipFailure, verify_dataset_bytes

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_RAW_KEYS = CONFIG_KEYS['relationships']
_SOURCE_COLUMNS = (*_RAW_KEYS, 'source_locator', 'occurrence_count')


def _group_source_rows(rows: DataFrame, occurrences: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructType

    fields = {field.name: field.dataType for field in rows.schema.fields}
    if (set(fields) != {*_RAW_KEYS, 'source_locator'} or len(fields) != len(rows.columns)
            or any(not isinstance(fields[name], StringType) for name in _RAW_KEYS)):
        raise RelationshipFailure('SOURCE_SCHEMA_MISMATCH')
    locator = fields['source_locator']
    if (not isinstance(locator, StructType)
            or any(name not in locator.names or not isinstance(locator[name].dataType, StringType)
                   for name in ('config', 'row_hash', 'object_ref'))
            or 'source_keys' not in locator.names or not isinstance(locator['source_keys'].dataType, StructType)
            or any(name not in locator['source_keys'].dataType.names
                   or not isinstance(locator['source_keys'].dataType[name].dataType, StringType)
                   for name in _RAW_KEYS)):
        raise RelationshipFailure('LOCATOR_SCHEMA_MISMATCH')
    if (len(occurrences.columns) != 2 or set(occurrences.columns) != {'source_locator', 'occurrence_count'}
            or occurrences.schema['source_locator'].dataType != locator
            or not isinstance(occurrences.schema['occurrence_count'].dataType, LongType)):
        raise RelationshipFailure('OCCURRENCE_SCHEMA_MISMATCH')

    invalid = (~F.col('source_locator.config').eqNullSafe(F.lit('relationships'))
               | ~F.coalesce(F.col('source_locator.row_hash').rlike(r'^[0-9a-f]{64}$'), F.lit(False))
               | F.col('source_locator.object_ref').isNull())
    for name in _RAW_KEYS:
        invalid = invalid | ~F.col(f'source_locator.source_keys.{name}').eqNullSafe(F.col(name))
    if rows.where(invalid).take(1):
        raise RelationshipFailure('INVALID_LOCATOR')
    return (rows.groupBy(*_RAW_KEYS, 'source_locator')
            .agg(F.count('*').alias('occurrence_count')))


def _catalog(documents: DataFrame, dispositions: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    for rows, keys in ((documents, ('id',)), (dispositions, ('id', 'config', 'reason'))):
        fields = {field.name: field.dataType for field in rows.schema.fields}
        if any(not isinstance(fields.get(key), StringType) for key in keys):
            raise RelationshipFailure('CATALOG_SCHEMA_MISMATCH')
    conflicts = (dispositions.where((F.col('config') == 'metadata') & (F.col('reason') == 'METADATA_CONFLICT'))
                 .select('id').distinct())
    catalog = documents.select('id', F.lit('resolved').alias('resolution')).unionByName(
        conflicts.select('id', F.lit('blocked_by_metadata_conflict').alias('resolution')))
    classify = F.udf(id_status, 'string', useArrow=False)
    # Enforce uniqueness across both statuses so neither endpoint join can multiply a row.
    if catalog.groupBy('id').count().where((F.col('count') != 1) | (classify('id') != 'PRESENT')).take(1):
        raise RelationshipFailure('CATALOG_INVALID_ID_OR_CARDINALITY')
    return catalog


def _resolve_endpoints(edges: DataFrame, catalog: DataFrame, sample_status: str) -> DataFrame:
    from pyspark.sql import functions as F

    for key, endpoint in (('doc_id', 'source'), ('other_doc_id', 'target')):
        resolution = f'{endpoint}_resolution'
        matches = catalog.select(F.col('id').alias(key), F.col('resolution').alias(resolution))
        edges = (edges.join(matches, key, 'left').fillna({resolution: 'outside_catalog'})
                 .withColumn(f'{endpoint}_catalog_id', F.when(F.col(resolution) == 'resolved', F.col(key))))
    return edges.select(*_SOURCE_COLUMNS, 'source_catalog_id', 'target_catalog_id',
                        'source_resolution', 'target_resolution', F.lit(sample_status).alias('target_sample_status'))


def _read_dataset(spark: SparkSession, store: Storage, dataset: dict) -> DataFrame:
    verify_dataset_bytes(store, dataset)
    paths = [entry['ref'].replace('s3://', 's3a://', 1) for entry in dataset['files']]
    rows = spark.read.parquet(*paths)
    if rows.schema.jsonValue() != dataset['schema']:
        raise RelationshipFailure('INPUT_SCHEMA_MISMATCH')
    return rows


def resolve_relationships(spark: SparkSession, request: dict, store: Storage) -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    inputs = {name: _read_dataset(spark, store, dataset) for name, dataset in request['inputs'].items()}
    grouped = _group_source_rows(inputs['relationships'], inputs['occurrences'])
    catalog = _catalog(inputs['documents'], inputs['source_dispositions']) #Các id không trùng của documents kèm theo cả resolution
    classify = F.udf(id_status, 'string', useArrow=False)
    classified = grouped.withColumns({f'{key}_status': classify(key) for key in _RAW_KEYS})
    reason = F.coalesce(*[
        F.when(F.col(f'{key}_status') != 'PRESENT', F.concat(F.lit(f'{key.upper()}_'), F.col(f'{key}_status')))
        for key in _RAW_KEYS
    ])
    classified = (classified.select(*_SOURCE_COLUMNS, reason.alias('reason'))
                  .persist(StorageLevel.DISK_ONLY))
    try:
        result = {
            #relationships là df có chứa key jon được với catalog và có key k 
            'relationships': _resolve_endpoints(classified.where('reason IS NULL'), catalog,
                                                request['config']['target_sample_status']),
            'quarantine': classified.where('reason IS NOT NULL'),
        }
        outputs, saved = {}, {}
        for name in DATASETS:
            ref = request['data_output_prefix'] + f'{name}/'
            path = ref.replace('s3://', 's3a://', 1)
            result[name].write.mode('errorifexists').parquet(path)
            saved[name] = spark.read.parquet(path)
            try:
                outputs[name] = dataset_evidence(store, ref, saved[name], saved[name].count())
            except LineageFailure as error:
                raise RelationshipFailure(error.error_code.removeprefix('LINEAGE_')) from error

        combined = saved['relationships'].select(*_SOURCE_COLUMNS, F.lit(None).cast('string').alias('reason')).unionByName(
            saved['quarantine'].select(*_SOURCE_COLUMNS, 'reason'))
        check_same_rows(classified, combined, 'RELATIONSHIP_SOURCE_ROWS_MISMATCH')
        check_occurrences(inputs['occurrences'], combined, 'relationships')
        totals = {name: saved[name].agg(F.sum('occurrence_count')).first()[0] or 0 for name in DATASETS}
        source = saved['relationships'].groupBy('source_resolution').agg(F.sum('occurrence_count').alias('total'))
        target = saved['relationships'].groupBy('target_resolution').agg(
            F.sum('occurrence_count').alias('total')
        ).collect()
        quarantine = saved['quarantine'].groupBy('reason').agg(F.sum('occurrence_count').alias('total'))
        labels = saved['relationships'].groupBy('relationship').agg(F.sum('occurrence_count').alias('total'))
        return {
            'outputs': outputs, 'occurrence_counts': totals,
            'source_resolution_counts': {row.source_resolution: row.total for row in source.collect()},
            'target_resolution_counts': {row.target_resolution: row.total for row in target},
            'quarantine_reason_counts': {row.reason: row.total for row in quarantine.collect()},
            'relationship_label_counts': {row.relationship: row.total for row in labels.collect()},
        }
    finally:
        classified.unpersist()
