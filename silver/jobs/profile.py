"""Full-value source profiling. No normalization, joins or row deletion."""
from datetime import datetime, timezone
from queue import Empty, Queue
from threading import Event, Lock

CONFIG_KEYS = {
    'metadata': ['id'], 'content': ['id'],
    'relationships': ['doc_id', 'other_doc_id', 'relationship'],
}
REQUIRED = {
    'metadata': ['id', 'title', 'so_ky_hieu', 'ngay_ban_hanh', 'loai_van_ban',
                 'ngay_co_hieu_luc', 'ngay_het_hieu_luc', 'nguon_thu_thap',
                 'ngay_dang_cong_bao', 'nganh', 'linh_vuc', 'co_quan_ban_hanh',
                 'chuc_danh', 'nguoi_ky', 'pham_vi', 'thong_tin_ap_dung', 'tinh_trang_hieu_luc'],
    'content': ['id', 'content_html'],
    'relationships': ['doc_id', 'other_doc_id', 'relationship'],
}


def now():
    return datetime.now(timezone.utc).isoformat()


def settings(max_concurrent_configs=2):
    if type(max_concurrent_configs) is not int or not 1 <= max_concurrent_configs <= 3:
        raise ValueError('max_concurrent_configs must be between 1 and 3')
    return {'stage': 'P2-01_SOURCE_PROFILE', 'max_concurrent_configs': max_concurrent_configs,
            'key_columns': CONFIG_KEYS, 'required_string_columns': REQUIRED,
            'percentiles': [0.5, 0.9, 0.99], 'percentile_accuracy': 10000,
            'count_mismatch_blocks': True}


def profile_config(spark, name, files, config, cancelled):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    def check_cancelled():
        if cancelled.is_set():
            raise RuntimeError('Profile cancelled')

    def column(field):
        return F.col('`' + field.replace('`', '``') + '`')

    check_cancelled()
    started = now()
    report = {'stage': 'SOURCE_PROFILE', 'config': name, 'started_at': started, 'input_files': files,
              'status': 'FAILED', 'warnings': [], 'blocking_errors': []}
    # Read each explicit object separately: do not let a merged/inferred schema
    # hide a missing column or an incompatible type in one source file.
    frames = []
    schemas = []
    for item in files:
        df = spark.read.option('ignoreCorruptFiles', 'false').option('ignoreMissingFiles', 'false').parquet(
            item['ref'].replace('s3://', 's3a://', 1))
        fields = {field.name: field.dataType for field in df.schema.fields}
        schemas.append({'ref': item['ref'], 'schema': df.schema.jsonValue()})
        expected = {field['name']: field.get('dtype') for field in item['source_reported_schema']}
        required = set(config['required_string_columns'][name]) | set(expected)
        missing = sorted(required - set(fields))
        incompatible = sorted(key for key in required & set(fields)
                              if not isinstance(fields[key], StringType))
        extra = sorted(set(fields) - set(config['required_string_columns'][name]))
        if missing or incompatible:
            report['blocking_errors'].append({'code': 'SCHEMA_INCOMPATIBLE', 'ref': item['ref'],
                                               'missing': missing, 'incompatible': incompatible})
        if extra:
            report['warnings'].append({'code': 'ADDITIONAL_COLUMNS', 'ref': item['ref'], 'columns': extra})
        frames.append(df)
    report['source_schemas'] = schemas
    if report['blocking_errors']:
        report['finished_at'] = now()
        return report
    df = frames[0]
    for frame in frames[1:]:
        df = df.unionByName(frame, allowMissingColumns=True)
    report['schema'] = df.schema.jsonValue()
    # Every source column contributes a value-dependent aggregate. Pushdown is
    # disabled by the entry point; this scan cannot be replaced by footer count.
    expressions = [F.count(F.lit(1)).alias('rows')]
    strings = []
    for index, field in enumerate(df.schema.fields):
        c = column(field.name)
        expressions.append(F.sum(F.when(c.isNull(), 1).otherwise(0)).alias(f'c{index}_null'))
        if isinstance(field.dataType, StringType):
            strings.append((index, field.name))
            expressions += [
                F.sum(F.when(c == '', 1).otherwise(0)).alias(f'c{index}_empty'),
                F.sum(F.when((F.length(c) > 0) & (F.length(F.regexp_replace(c, r'\s', '')) == 0), 1)
                      .otherwise(0)).alias(f'c{index}_whitespace'),
                F.sum(F.when(c.isNotNull() & ~F.call_function('is_valid_utf8', c), 1)
                      .otherwise(0)).alias(f'c{index}_invalid_utf8'),
            ]
            for unit, length in [('chars', F.length(c)), ('bytes', F.length(F.encode(c, 'UTF-8')))]:
                expressions += [F.min(length).alias(f'c{index}_{unit}_min'),
                                F.max(length).alias(f'c{index}_{unit}_max'),
                                F.sum(length.cast('long')).alias(f'c{index}_{unit}_sum'),
                                F.avg(length).alias(f'c{index}_{unit}_avg'),
                                F.percentile_approx(length, config['percentiles'],
                                                    config['percentile_accuracy']).alias(f'c{index}_{unit}_p')]
        else:
            # Materialize values of additional non-string columns as JSON too.
            size = F.length(F.encode(F.to_json(F.struct(c)), 'UTF-8'))
            expressions.append(F.sum(size.cast('long')).alias(f'c{index}_value_bytes'))
    check_cancelled()
    values = df.agg(*expressions).first().asDict()
    report['row_count'] = values['rows']
    report['columns'] = {}
    for index, field in enumerate(df.schema.fields):
        metrics = {'null_count': values[f'c{index}_null'] or 0}
        if (index, field.name) in strings:
            metrics.update(empty_string_count=values[f'c{index}_empty'] or 0,
                           whitespace_only_count=values[f'c{index}_whitespace'] or 0,
                           invalid_utf8_count=values[f'c{index}_invalid_utf8'] or 0)
            if metrics['invalid_utf8_count']:
                report['blocking_errors'].append({'code': 'INVALID_UTF8', 'column': field.name})
            for unit in ('chars', 'bytes'):
                metrics[f'length_{unit}'] = {
                    key: values[f'c{index}_{unit}_{suffix}']
                    for key, suffix in [('min', 'min'), ('max', 'max'), ('total', 'sum'), ('mean', 'avg'),
                                        ('approx_percentiles', 'p')]
                }
        else:
            metrics['serialized_value_bytes'] = values[f'c{index}_value_bytes'] or 0
        report['columns'][field.name] = metrics
    keys = config['key_columns'][name]
    check_cancelled()
    # Null key rows have their own counter; exclude them from duplicate groups.
    missing_key = None
    for key in keys:
        condition = column(key).isNull() | (F.length(F.trim(column(key))) == 0)
        missing_key = condition if missing_key is None else missing_key | condition
    grouped = df.filter(~missing_key).groupBy(*[column(key) for key in keys]).count().filter(F.col('count') > 1)
    duplicates = grouped.agg(F.count('*').alias('groups'), F.sum('count').alias('rows'),
                             F.sum(F.col('count') - 1).alias('extra')).first()
    check_cancelled()
    missing_key_rows = df.filter(missing_key).count()
    report['keys'] = {'columns': keys, 'duplicate_groups': duplicates['groups'],
                      'rows_in_duplicate_groups': duplicates['rows'] or 0,
                      'extra_rows': duplicates['extra'] or 0,
                      'missing_key_rows': missing_key_rows}
    expected_counts = [item.get('source_reported_num_rows') for item in files]
    expected_count = sum(expected_counts) if all(type(n) is int and n >= 0 for n in expected_counts) else None
    report['count_check'] = {'expected': expected_count, 'actual': values['rows'],
                             'matches': None if expected_count is None else expected_count == values['rows']}
    if expected_count is None:
        report['warnings'].append({'code': 'SOURCE_COUNT_UNAVAILABLE'})
    elif expected_count != values['rows'] and config['count_mismatch_blocks']:
        report['blocking_errors'].append({'code': 'ROW_COUNT_MISMATCH'})
    if report['keys']['extra_rows'] or report['keys']['missing_key_rows']:
        report['warnings'].append({'code': 'KEY_QUALITY_OBSERVATIONS'})
    report.update(status='FAILED' if report['blocking_errors'] else 'SUCCEEDED', finished_at=now(),
                  percentiles={'probabilities': config['percentiles'], 'accuracy': config['percentile_accuracy']},
                  full_value_scan=True)
    return report


def profile_all(spark, request, publish):
    """Bounded PySpark-aware threads, independent groups and fail-fast admission."""
    from pyspark import InheritableThread
    queue = Queue()
    for name in CONFIG_KEYS:
        queue.put(name)
    cancelled, lock = Event(), Lock()
    reports, errors = {}, []
    groups = {name: f"{request['execution_id']}:{name}" for name in CONFIG_KEYS}
    sc = spark.sparkContext

    def worker():
        while not cancelled.is_set():
            try:
                name = queue.get_nowait()
            except Empty:
                return
            sc.setLocalProperty('spark.scheduler.pool', name)
            sc.setJobGroup(groups[name], f'Profile {name}', interruptOnCancel=True)
            published = False
            try:
                report = profile_config(spark, name, request['inputs'][name], request['config'], cancelled)
                report.update(silver_build_id=request['silver_build_id'], execution_id=request['execution_id'],
                              input_fingerprint=request['input_fingerprint'], request_sha256=request['request_sha256'])
                artifact = publish(name, report)
                published = True
                if report['status'] != 'SUCCEEDED':
                    raise RuntimeError('Blocking profile results')
                with lock:
                    reports[name] = artifact
            except Exception:
                if not published:
                    try:
                        publish(name, {
                            'config': name, 'status': 'FAILED', 'error_code': 'SOURCE_PROFILE_ERROR',
                            'silver_build_id': request['silver_build_id'],
                            'execution_id': request['execution_id'],
                            'request_sha256': request['request_sha256'],
                            'input_files': request['inputs'][name], 'finished_at': now(),
                        })
                    except Exception:
                        pass  # Publication failure still makes the whole job fail.
                with lock:
                    errors.append(name)
                cancelled.set()
                for group in groups.values():
                    sc.cancelJobGroup(group)
            finally:
                sc.setLocalProperty('spark.scheduler.pool', None)
                sc.setLocalProperty('spark.jobGroup.id', None)
                sc.setLocalProperty('spark.job.description', None)
                queue.task_done()
    threads = [InheritableThread(target=worker) for _ in range(request['config']['max_concurrent_configs'])]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if errors or set(reports) != set(CONFIG_KEYS):
        raise RuntimeError('Source profiling failed; inspect per-config reports and container logs')
    return reports
