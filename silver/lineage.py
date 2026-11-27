"""Source row identity rules. No normalization, deduplication or physical row IDs."""
from __future__ import annotations

import hashlib
import json
import re
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame


CONFIG_KEYS = {
    'metadata': ('id',), 'content': ('id',),
    'relationships': ('doc_id', 'other_doc_id', 'relationship'),
}
ROW_HASH_VERSION = 'spark-json-source-row-v1'


class LineageFailure(RuntimeError):
    """A structured source-lineage failure."""

    def __init__(self, error_code: str):
        super().__init__(error_code)
        self.error_code = error_code


def settings() -> dict:
    return {'stage': 'P2-02_SOURCE_LINEAGE', 'row_hash_version': ROW_HASH_VERSION,
            'payload': 'all_source_columns', 'preserve_occurrences': True,
            'canonical_json': {'ignoreNullFields': 'false', 'timeZone': 'UTC'}}


def content_hash(value: object) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True,
                     separators=(',', ':'), allow_nan=False).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()


def validate_inputs(inputs: dict, bronze_bucket: str) -> None:
    if not isinstance(inputs, dict) or set(inputs) != set(CONFIG_KEYS):
        raise ValueError('Lineage requires exactly the three source configs')
    seen = set()
    for name, files in inputs.items():
        if not isinstance(files, list) or not files:
            raise ValueError('Lineage input files are missing')
        for item in files:
            uri = urlsplit(item['ref'])
            if (uri.scheme != 's3' or uri.netloc != bronze_bucket or uri.username
                    or uri.query or uri.fragment or not uri.path.removeprefix('/')
                    or item['config'] != name or not isinstance(item['split'], str) or not item['split']
                    or re.fullmatch(r'[0-9a-f]{64}', item['sha256']) is None
                    or type(item['size_bytes']) is not int or item['size_bytes'] < 1):
                raise ValueError('Unexpected lineage source object')
            if item['ref'] in seen:
                raise ValueError('Duplicate lineage input object')
            seen.add(item['ref'])


def source_columns(df: DataFrame) -> list[str]:
    """Only deterministic scalar source types are supported by version 1.

    Float/decimal/binary/nested values require explicit canonical rules in a
    later version rather than an implicit cast that changes source identity.
    """
    from pyspark.sql.types import BooleanType, ByteType, IntegerType, LongType, ShortType, StringType
    fields = df.schema.fields
    if len({field.name for field in fields}) != len(fields) or 'source_locator' in df.columns:
        raise LineageFailure('LINEAGE_SOURCE_COLUMN_CONFLICT')
    allowed = (StringType, BooleanType, ByteType, ShortType, IntegerType, LongType)
    if any(not isinstance(field.dataType, allowed) for field in fields):
        raise LineageFailure('LINEAGE_UNSUPPORTED_SOURCE_TYPE')
    return sorted(df.columns)


def row_hash_expression(df: DataFrame) -> Column:
    """Versioned Spark JSON with sorted columns, explicit nulls and scalar types.

    The schema is part of the payload: string '123' and integer 123 differ.
    UTF-8 strings, whitespace and HTML are used as-is. No run/partition ID enters
    this hash. Spark version is pinned in the request/build identity.
    """
    from pyspark.sql import functions as F
    columns = source_columns(df)
    types = {field.name: field.dataType.simpleString() for field in df.schema.fields}
    schema = [{'name': name, 'type': types[name]} for name in columns]
    payload = F.struct(*[F.col('`' + name.replace('`', '``') + '`').alias(name) for name in columns])
    document = F.struct(F.lit(ROW_HASH_VERSION).alias('algorithm'),
                        F.lit(json.dumps(schema, ensure_ascii=False, sort_keys=True,
                                         separators=(',', ':'))).alias('schema'),
                        payload.alias('payload'))
    return F.sha2(F.to_json(document, settings()['canonical_json']), 256)


def attach_locator(df: DataFrame, item: dict, *, snapshot_id: str, bronze_run_id: str) -> DataFrame:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType
    columns = source_columns(df)
    keys = CONFIG_KEYS[item['config']]
    fields = {field.name: field.dataType for field in df.schema.fields}
    row_hash = row_hash_expression(df)
    locator = F.struct(
        F.lit(item['ref']).alias('object_ref'), F.lit(item['sha256']).alias('object_sha256'),
        F.lit(item['source_path']).alias('source_path'),
        F.lit(item['config']).alias('config'), F.lit(item['split']).alias('split'),
        F.lit(snapshot_id).alias('snapshot_id'), F.lit(bronze_run_id).alias('bronze_run_id'),
        (F.col('id') if 'id' in keys else F.lit(None).cast('string')).alias('source_id'),
        F.struct(*[F.col(key).alias(key) for key in keys]).alias('source_keys'),
        row_hash.alias('row_hash'), F.lit(ROW_HASH_VERSION).alias('row_hash_version'),
    )
    return df.select(*[F.col('`' + name.replace('`', '``') + '`') for name in columns],
                     locator.alias('source_locator'))
