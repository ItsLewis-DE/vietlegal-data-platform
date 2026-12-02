"""Schema, key and occurrence checks for the document reconciliation stage."""
from __future__ import annotations

from typing import TYPE_CHECKING

from silver.normalize import DATE_COLUMNS, METADATA_COLUMNS

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


class ReconcileFailure(RuntimeError):
    def __init__(self, reason: str):
        self.error_code = f'RECONCILE_DOCUMENTS_{reason}'
        super().__init__(self.error_code)


def check_source_schema(rows: DataFrame, occurrences: DataFrame, name: str) -> None:
    from pyspark.sql.types import DateType, LongType, StringType, StructType

    fields = {field.name: field.dataType for field in rows.schema.fields}
    expected = {'id', 'content_html', 'source_locator'}
    if name == 'metadata':
        expected = {*METADATA_COLUMNS, 'source_locator', 'normalizer_version'}
    if set(fields) != expected or len(fields) != len(rows.schema.fields):
        raise ReconcileFailure(f'{name.upper()}_SCHEMA_MISMATCH')
    locator = fields['source_locator']
    if not isinstance(locator, StructType):
        raise ReconcileFailure('INVALID_LOCATOR_SCHEMA')
    locator_fields = {field.name: field.dataType for field in locator.fields}
    if any(not isinstance(locator_fields.get(key), StringType)
           for key in ('source_id', 'row_hash', 'config', 'object_ref')):
        raise ReconcileFailure('INVALID_LOCATOR_SCHEMA')
    for column in expected - {'source_locator'}:
        field = fields[column]
        if name == 'metadata' and column in DATE_COLUMNS:
            if not isinstance(field, StructType) or [(f.name, f.dataType) for f in field] != [
                ('raw_value', StringType()), ('parsed_value', DateType()), ('parse_status', StringType()),
            ]:
                raise ReconcileFailure('METADATA_SCHEMA_MISMATCH')
        elif not isinstance(field, StringType):
            raise ReconcileFailure(f'{name.upper()}_SCHEMA_MISMATCH')

    occurrence_fields = {field.name: field.dataType for field in occurrences.schema.fields}
    if (set(occurrences.columns) != {'source_locator', 'occurrence_count'} or len(occurrences.columns) != 2
            or occurrence_fields['source_locator'] != locator
            or not isinstance(occurrence_fields['occurrence_count'], LongType)):
        raise ReconcileFailure(f'{name.upper()}_OCCURRENCE_SCHEMA_MISMATCH')


def check_locators(rows: DataFrame, name: str) -> None:
    from pyspark.sql import functions as F

    invalid = (F.col('source_locator').isNull()
               | ~F.col('source_locator.source_id').eqNullSafe(F.col('id'))
               | ~F.col('source_locator.config').eqNullSafe(F.lit(name))
               | ~F.coalesce(F.col('source_locator.row_hash').rlike(r'^[0-9a-f]{64}$'), F.lit(False)))
    if rows.where(invalid).take(1):
        raise ReconcileFailure(f'{name.upper()}_INVALID_LOCATOR')


def check_same_rows(expected: DataFrame, actual: DataFrame, error: str) -> None:
    if expected.exceptAll(actual).take(1) or actual.exceptAll(expected).take(1):
        raise ReconcileFailure(error)


def check_occurrences(expected: DataFrame, dispositions: DataFrame, name: str) -> None:
    from pyspark.sql import functions as F

    actual = (dispositions.groupBy('source_locator')
              .agg(F.sum('occurrence_count').alias('occurrence_count')))
    check_same_rows(expected.select('source_locator', 'occurrence_count'),
                    actual, f'{name.upper()}_OCCURRENCE_MISMATCH')
