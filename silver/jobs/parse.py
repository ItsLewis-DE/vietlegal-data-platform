"""Parse one selected P2-04 catalog, streaming HTML through Python workers."""
from __future__ import annotations

from collections import Counter
from functools import partial
import hashlib
import json
from pathlib import Path
import re
import time
from typing import TYPE_CHECKING, Iterable, Iterator

from bronze.storage import Storage
from silver.jobs.lineage import dataset_evidence
from silver.lineage import LineageFailure
from silver.normalize_report import verify_dataset_bytes
from silver.parse_report import DATASETS, ParseFailure, read_sample, verify_counts
from silver.parser.artifacts import parse_document

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, Row, SparkSession
    from pyspark.sql.types import StructType

COLUMNS = ('id', 'content_status', 'content_html', 'metadata_locator', 'content_locator')
BUILD_STRINGS = ('silver_build_id', 'snapshot_id', 'document_key', 'document_version_id', 'content_status',
                 'parse_artifact_id', 'parse_status', 'error_code')
ARTIFACT_STRINGS = ('document_key', 'parse_artifact_id', 'html_hash', 'pipeline_version', 'parser_spec_hash',
                    'status', 'structure_status', 'parser_version', 'structure_version', 'table_version',
                    'span_version', 'normalized_text')
JSON_COLUMNS = ('blocks', 'components', 'nodes', 'mentions', 'tables', 'warnings')


def _result_schema(documents: DataFrame) -> StructType:
    from pyspark.sql.types import StructType

    build = StructType()
    for key in BUILD_STRINGS:
        build.add(key, 'string')
    for key in ('metadata_locator', 'content_locator'):
        build.add(key, documents.schema[key].dataType)
    artifact = StructType()
    for key in (*ARTIFACT_STRINGS, *JSON_COLUMNS):
        artifact.add(key, 'string')
    return (StructType().add('shard_id', 'integer').add('build', build).add('artifact', artifact)
            .add('html_kind', 'string'))


def _html_kind(doc: dict) -> str:
    """A coarse diagnostic for full runs, including HTML that cannot be parsed."""
    if doc['content_status'] != 'matched':
        return doc['content_status']
    html = doc['content_html']
    if not html or not html.strip():
        return 'html_empty'
    if re.search(r'<table\b', html, re.I):
        return 'complex_table' if re.search(r'\b(?:row|col)span\s*=', html, re.I) else 'table'
    if re.search(r'phụ\s+lục\b', html, re.I):
        return 'appendix'
    return 'other'


def parse_partition(rows: Iterable[Row], *, context: dict, config: dict) -> Iterator[dict]:
    for row in rows:
        doc = row.asDict(recursive=True)
        result = parse_document(doc, context, config['parser_spec'])
        build = result['build_document']
        key_hash = hashlib.sha256(build['document_key'].encode('utf-8')).digest()
        artifact = result['parse_artifact']
        if artifact is not None:
            # Recursive blocks/tables have no fixed maximum nesting depth.
            for field in JSON_COLUMNS:
                artifact[field] = json.dumps(artifact[field], ensure_ascii=False, separators=(',', ':'), allow_nan=False)
        yield {'shard_id': int.from_bytes(key_hash, 'big') % config['shard_count'],
               'build': build, 'artifact': artifact, 'html_kind': _html_kind(doc)}


def select_documents(df: DataFrame, request: dict) -> tuple[DataFrame, int]:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructType

    config = request['config']
    if (any(df.columns.count(name) != 1 for name in COLUMNS)
            or any(not isinstance(df.schema[name].dataType, StringType) for name in COLUMNS[:3])
            or any(not isinstance(df.schema[name].dataType, StructType) for name in COLUMNS[3:])):
        raise ParseFailure('INPUT_SCHEMA_MISMATCH')
    documents = df.select(*COLUMNS)
    if config['parse_mode'] == 'full':
        return documents, request['inputs']['documents']['row_count'] #Trả ra df và số dòng
    scope, members = read_sample(config['sample']['sample_id'], request['snapshot_id'], config['namespace'])
    #Trả ra các trường thông tin của sample và list dòng trong sample
    #Truong sample_id de tim dung thu muc lay sample
    #Cac truong con lai de kiem tra co dung file manifest dang can hay k
    if scope != config['sample']:
        raise ParseFailure('SAMPLE_CHANGED')
    ids = df.sparkSession.createDataFrame([(item['id'],) for item in members], 'id string')
    return documents.join(F.broadcast(ids), 'id', 'left_semi'), len(members)


def _summary(results: DataFrame, expected: int) -> dict:
    # Only small aggregates leave Spark. Never collect HTML, nodes or full artifacts.
    counts = Counter(parsed=0, skipped=0, failed=0)
    errors, by_kind = Counter(), Counter()
    for row in results.groupBy('build.parse_status', 'build.error_code', 'html_kind').count().collect():
        status, code, kind, count = row
        counts[status] += count
        if code:
            errors[code] += count
        if status == 'failed':
            by_kind[kind] += count
    if sum(counts.values()) != expected or results.select('build.document_key').distinct().count() != expected:
        raise ParseFailure('DOCUMENT_MEMBERSHIP_MISMATCH')
    return {'counts': {'selected': expected, **counts}, 'error_counts': dict(errors),
            'failed_by_html_kind': dict(by_kind)}


def _write_results(spark: SparkSession, results: DataFrame, root: str, counts: dict) -> dict:
    from pyspark.sql import functions as F

    datasets = {
        'build_documents': (results.select('build.*', 'shard_id'), counts['selected']),
        'parse_artifacts': (results.where(F.col('artifact').isNotNull()).select('artifact.*', 'shard_id'),
                            counts['parsed']),
    }
    saved = {}
    for name, (df, count) in datasets.items():
        path = root.replace('s3://', 's3a://', 1) + name + '/'
        writer = df.write.mode('errorifexists')
        # A partitioned empty write produces no readable Parquet schema.
        if count:
            writer = writer.partitionBy('shard_id')
        writer.parquet(path)
        saved[name] = spark.read.parquet(path)
        if saved[name].count() != count:
            raise ParseFailure('OUTPUT_COUNT_MISMATCH')
    keys = ('document_key', 'parse_artifact_id', 'shard_id')
    parsed = saved['build_documents'].where("parse_status = 'parsed'").select(*keys)
    artifacts = saved['parse_artifacts'].select(*keys)
    if parsed.exceptAll(artifacts).take(1) or artifacts.exceptAll(parsed).take(1):
        raise ParseFailure('ARTIFACT_LINK_MISMATCH')
    return saved


def parse_documents(spark: SparkSession, request: dict, store: Storage) -> dict:
    from pyspark import StorageLevel

    start = time.monotonic()
    dataset = request['inputs']['documents']
    verify_dataset_bytes(store, dataset)
    paths = [item['ref'].replace('s3://', 's3a://', 1) for item in dataset['files']]
    df = spark.read.parquet(*paths)
    if df.schema.jsonValue() != dataset['schema']:
        raise ParseFailure('INPUT_SCHEMA_MISMATCH')
    documents, expected = select_documents(df, request) #Trả về df đã lọc và số dòng của df đó
    context = {'namespace': request['config']['namespace'], 'silver_build_id': request['silver_build_id'],
               'snapshot_id': request['snapshot_id']}
    process = partial(parse_partition, context=context, config=request['config'])
    results = spark.createDataFrame(documents.rdd.mapPartitions(process), _result_schema(documents))
    # Materialize once before deriving the two outputs and metrics.
    results.persist(StorageLevel.DISK_ONLY)
    try:
        summary = _summary(results, expected)
        root = request['data_output_prefix']
        saved = _write_results(spark, results, root, summary['counts'])
    finally:
        results.unpersist()
    outputs = {}
    for name in DATASETS:
        count = expected if name == 'build_documents' else summary['counts']['parsed']
        try:
            outputs[name] = dataset_evidence(store, root + name + '/', saved[name], count, sharded=bool(count))
        except LineageFailure as error:
            raise ParseFailure(error.error_code.removeprefix('LINEAGE_')) from error
    elapsed = time.monotonic() - start
    report = {**summary, 'outputs': outputs, 'performance': {
        'duration_seconds': elapsed, 'documents_per_second': expected / elapsed,
    }}
    verify_counts(report, expected)
    return report
