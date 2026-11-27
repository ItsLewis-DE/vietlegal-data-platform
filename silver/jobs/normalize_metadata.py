"""Read verified lineage metadata, preserve rows, and write normalized Parquet."""
from __future__ import annotations

from typing import TYPE_CHECKING

from bronze.storage import Storage
from silver.jobs.lineage import dataset_evidence
from silver.lineage import LineageFailure
from silver.normalize import (
    DATE_COLUMNS, DATE_STATUSES, ID_STATUSES, METADATA_COLUMNS, TEXT_COLUMNS, VERSION,
    NormalizeFailure, id_status, normalize_text, parse_date,
)
from silver.normalize_report import verify_dataset_bytes

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def normalize_rows(df: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F
    from pyspark.sql.types import DateType, StringType, StructField, StructType

    fields = {field.name: field.dataType for field in df.schema.fields}
    if (len(fields) != len(df.schema.fields) or set(fields) != {*METADATA_COLUMNS, 'source_locator'}
            or any(not isinstance(fields[name], StringType) for name in METADATA_COLUMNS)
            or not isinstance(fields['source_locator'], StructType)):
        raise NormalizeFailure('NORMALIZE_METADATA_SOURCE_SCHEMA_MISMATCH')

    date_type = StructType([
        StructField('raw_value', StringType()),
        StructField('parsed_value', DateType()),
        StructField('parse_status', StringType()),
    ])
    # Hàm xử lí, kiểu dữ liệu kết quả, 
    parse = F.udf(parse_date, date_type, useArrow=False)
    normalize = F.udf(normalize_text, StringType(), useArrow=False)
    check_id = F.udf(id_status, StringType(), useArrow=False)
    return df.select(
        'id', 'source_locator', F.lit(VERSION).alias('normalizer_version'),
        check_id('id').alias('_id_status'),
        *[parse(name).alias(name) for name in DATE_COLUMNS],
        *[normalize(name).alias(name) for name in TEXT_COLUMNS]
    )


def quality_counts(rows: DataFrame) -> dict:
    from pyspark.sql import functions as F

    metrics = rows.agg(
        F.count('*').alias('source_rows'),
        *[F.count_if(F.col('_id_status') == status).alias(f'id_{status}') for status in ID_STATUSES],
        *[F.count_if(F.col(f'{name}.parse_status') == status).alias(f'{name}_{status}')
          for name in DATE_COLUMNS for status in DATE_STATUSES]
    ).first()
    return {
        'source_rows': metrics['source_rows'],
        'id_status_counts': {status: metrics[f'id_{status}'] for status in ID_STATUSES},
        'date_status_counts': {name: {status: metrics[f'{name}_{status}'] for status in DATE_STATUSES}
                               for name in DATE_COLUMNS}
    }


def normalize_metadata(spark: SparkSession, request: dict, output: Storage) -> dict:
    dataset = request['metadata_input']
    if len(dataset['files']) != 1:
        raise NormalizeFailure('NORMALIZE_METADATA_EXPECTED_ONE_FILE')
    verify_dataset_bytes(output, dataset)
    ref = dataset['files'][0]['ref'].replace('s3://', 's3a://', 1)
    source = spark.read.parquet(ref)
    if source.schema.jsonValue() != dataset['schema']:
        raise NormalizeFailure('NORMALIZE_METADATA_SOURCE_SCHEMA_MISMATCH')
    rows = normalize_rows(source).persist()
    try:
        metrics = quality_counts(rows)
        if metrics['source_rows'] != dataset['row_count']:
            raise NormalizeFailure('NORMALIZE_METADATA_SOURCE_COUNT_MISMATCH')
        ref = request['data_output_prefix'] + 'rows/'
        path = ref.replace('s3://', 's3a://', 1)
        rows.select(*METADATA_COLUMNS, 'source_locator', 'normalizer_version').write.mode('errorifexists').parquet(path)
        saved = spark.read.parquet(path)
        output_count = saved.count()
        if output_count != metrics['source_rows']:
            raise NormalizeFailure('NORMALIZE_METADATA_ROW_COUNT_MISMATCH')
        # Equal counts plus one multiset subtraction account for repeated locators.
        if source.select('id', 'source_locator').exceptAll(saved.select('id', 'source_locator')).take(1):
            raise NormalizeFailure('NORMALIZE_METADATA_LINEAGE_MISMATCH')
        try:
            evidence = dataset_evidence(output, ref, saved, output_count)
        except LineageFailure as error:
            raise NormalizeFailure(error.error_code.replace('LINEAGE_', 'NORMALIZE_METADATA_', 1)) from error
        return {**metrics, 'rows': evidence}
    finally:
        rows.unpersist()
