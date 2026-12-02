"""Join reconciled source rows and account for every source occurrence."""
from __future__ import annotations

from typing import TYPE_CHECKING

from bronze.storage import Storage
from silver.checks import (
    ReconcileFailure, check_locators, check_occurrences, check_same_rows, check_source_schema, check_unique_ids,
)
from silver.jobs.lineage import dataset_evidence
from silver.lineage import LineageFailure
from silver.normalize import id_status
from silver.reconcile_report import DATASETS, verify_dataset_bytes

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_DISPOSITION_COLUMNS = ('config', 'id', 'source_locator', 'reason', 'occurrence_count')

def _group_ids(index: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return (index.where(F.col('id_status') == 'PRESENT').groupBy('id')
            .agg(F.countDistinct('source_locator.row_hash').alias('variants'),
                 F.min('source_locator').alias('selected_locator')))


def _dispositions(index: DataFrame, reasons: DataFrame, name: str) -> DataFrame:
    from pyspark.sql import functions as F

    rows = index.join(reasons, 'id', 'left')
    invalid = F.when(F.col('id_status') != 'PRESENT', F.concat(F.lit('ID_'), F.col('id_status')))
    reason = F.coalesce(invalid, F.col('block_reason'))
    selected = F.col('source_locator').eqNullSafe(F.col('selected_locator')) #Cho biết locatior này có được chọn làm đại diện hay k
    rows = rows.select(
        F.lit(name).alias('config'), 'id', 'source_locator',
        F.explode(F.when(reason.isNotNull(), F.array(F.struct(reason.alias('reason'), 'occurrence_count')))
                  .otherwise(F.array(
                      F.struct(F.lit('USED').alias('reason'), selected.cast('long').alias('occurrence_count')),
                      F.struct(F.lit('EXACT_DUPLICATE').alias('reason'),
                               (F.col('occurrence_count') - selected.cast('long')).alias('occurrence_count')),
                  ))).alias('disposition'),
    )
    return rows.select('config', 'id', 'source_locator', 'disposition.*').where('occurrence_count > 0')


def _select_payload(rows: DataFrame, selected: DataFrame, locator_name: str) -> DataFrame:
    return (rows.join(selected.select('id', 'source_locator'), ['id', 'source_locator'])
            .dropDuplicates(['id']).withColumnRenamed('source_locator', locator_name))


def reconcile_rows(metadata: DataFrame, content: DataFrame,
                   metadata_occurrences: DataFrame, content_occurrences: DataFrame) -> dict[str, DataFrame]:
    from pyspark.sql import functions as F

    classify_id = F.udf(id_status, 'string', useArrow=False)
    indexes = {}
    for name, rows, occurrences in (
        ('metadata', metadata, metadata_occurrences), ('content', content, content_occurrences),
    ):
        check_source_schema(rows, occurrences, name)
        check_locators(rows, name)
        indexes[name] = (rows.groupBy('id', 'source_locator').agg(F.count('*').alias('occurrence_count'))
                         .withColumn('id_status', classify_id('id')))
    meta_ids = _group_ids(indexes['metadata'])
    content_ids = _group_ids(indexes['content'])

    metadata_reasons = meta_ids.select(
        'id', 'selected_locator',
        F.when(F.col('variants') > 1, 'METADATA_CONFLICT').alias('block_reason'),
    )
    content_reasons = content_ids.join(
        meta_ids.select('id', F.col('variants').alias('metadata_variants')), 'id', 'left',
    ).select(
        'id', 'selected_locator',
        F.when(F.col('metadata_variants').isNull(), 'ORPHAN_CONTENT')
        .when(F.col('metadata_variants') > 1, 'BLOCKED_BY_METADATA_CONFLICT')
        .when(F.col('variants') > 1, 'CONTENT_CONFLICT').alias('block_reason'),
    ) #Đánh dấu lỗi vào block_reason
    dispositions = _dispositions(indexes['metadata'], metadata_reasons, 'metadata').unionByName(
        _dispositions(indexes['content'], content_reasons, 'content'))
    metadata_selected = dispositions.where("config = 'metadata' AND reason == 'USED'").select(
        'id','source_locator')
    content_selected = dispositions.where("config = 'content' AND reason == 'USED'").select(
        'id','source_locator')

    selected_meta = _select_payload(metadata, metadata_selected, 'metadata_locator')
    selected_content = _select_payload(content, content_selected, 'content_locator')
    content_status = content_ids.select(
        'id', F.when(F.col('variants') > 1, 'content_conflict').otherwise('matched').alias('content_status'))
    documents = (selected_meta.join(selected_content, 'id', 'left').join(content_status, 'id', 'left')
                 .fillna({'content_status': 'missing_content_in_snapshot'}))
    return {'documents': documents, 'source_dispositions': dispositions,
            'quarantine': dispositions.where(~F.col('reason').isin('USED', 'EXACT_DUPLICATE'))}


def _read_dataset(spark: SparkSession, store: Storage, dataset: dict) -> DataFrame:
    verify_dataset_bytes(store, dataset)
    paths = [entry['ref'].replace('s3://', 's3a://', 1) for entry in dataset['files']]
    rows = spark.read.parquet(*paths)
    if rows.schema.jsonValue() != dataset['schema']:
        raise ReconcileFailure('INPUT_SCHEMA_MISMATCH')
    return rows


def reconcile_documents(spark: SparkSession, request: dict, store: Storage) -> dict:
    from pyspark.sql import functions as F

    inputs = {name: _read_dataset(spark, store, dataset) for name, dataset in request['inputs'].items()}
    result = reconcile_rows(inputs['metadata'], inputs['content'],
                            inputs['metadata_occurrences'], inputs['content_occurrences'])
    outputs, saved = {}, {}
    for name in DATASETS:
        ref = request['data_output_prefix'] + f'{name}/'
        path = ref.replace('s3://', 's3a://', 1)
        result[name].write.mode('errorifexists').parquet(path)
        saved[name] = spark.read.parquet(path)

    documents, dispositions, quarantine = (saved[name] for name in DATASETS)
    check_same_rows(dispositions.where(~F.col('reason').isin('USED', 'EXACT_DUPLICATE')).select(*_DISPOSITION_COLUMNS),
                    quarantine.select(*_DISPOSITION_COLUMNS), 'QUARANTINE_MEMBERSHIP_MISMATCH')
    counts, affected_ids = {}, {}
    for name in ('metadata', 'content'):
        selected = dispositions.where(F.col('config') == name)
        check_occurrences(inputs[f'{name}_occurrences'], selected, name)
        counts[name] = {row.reason: row.total for row in
                        selected.groupBy('reason').agg(F.sum('occurrence_count').alias('total')).collect()}
        if sum(counts[name].values()) != request['inputs'][name]['row_count']:
            raise ReconcileFailure(f'{name.upper()}_SOURCE_COUNT_MISMATCH')
        affected_ids[name] = {row.reason: row.ids for row in
                              selected.where(~F.col('reason').startswith('ID_')).groupBy('reason')
                              .agg(F.countDistinct('id').alias('ids')).collect()}

    statuses = {row.content_status: row['count'] for row in documents.groupBy('content_status').count().collect()}
    for name, dataset in saved.items():
        try:
            outputs[name] = dataset_evidence(store, request['data_output_prefix'] + f'{name}/', dataset, dataset.count())
        except LineageFailure as error:
            raise ReconcileFailure(error.error_code.removeprefix('LINEAGE_')) from error
    return {'outputs': outputs, 'source_counts': counts, 'source_id_counts': affected_ids,
            'document_status_counts': statuses}
