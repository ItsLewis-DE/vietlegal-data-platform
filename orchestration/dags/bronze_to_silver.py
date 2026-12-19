from datetime import datetime, timedelta, timezone
import os

from airflow.sdk import DAG, task, get_current_context


def _spark_environment() -> dict[str, str]:
    return {
        'AWS_ACCESS_KEY_ID': os.environ['MINIO_SILVER_ACCESS_KEY'],
        'AWS_SECRET_ACCESS_KEY': os.environ['MINIO_SILVER_SECRET_KEY'],
        'AWS_DEFAULT_REGION': os.getenv('MINIO_REGION', 'us-east-1'),
        'MINIO_ENDPOINT': os.environ['MINIO_ENDPOINT'],
        'MINIO_OPS_BUCKET': os.getenv('MINIO_OPS_BUCKET', 'ops'),
    }


with DAG(
    dag_id='bronze_to_silver', start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None, catchup=False, max_active_runs=1,
    default_args={'retries': 2, 'retry_delay': timedelta(seconds=30)},
    tags=['bronze', 'silver', 'source-profile'],
    doc_md='Bronze → Silver build preparation → source profile → source lineage → normalize metadata → '
           'reconcile documents → resolve relationships → parse documents (parse_mode=sample or full). '
           'Publish or reuse the Silver manifest, then load its PostgreSQL projection.',
) as dag:
    @task
    def prepare():
        from orchestration.pipeline import prepare_run
        ctx = get_current_context()
        return prepare_run(ctx['dag'].dag_id, ctx['run_id'], dict(ctx['dag_run'].conf or {}))

    @task
    def pin_source(pointer):
        from orchestration.pipeline import pin
        return pin(pointer)

    @task
    def plan_ingestion(pointer):
        from orchestration.pipeline import plan
        return plan(pointer)

    @task(execution_timeout=timedelta(hours=4))
    def download_ingestion(pointer):
        from orchestration.pipeline import download
        return download(pointer)

    @task
    def prepare_silver(pointer):
        from orchestration.pipeline import prepare_build
        return prepare_build(pointer)

    @task.branch
    def silver_path(pointer):
        if pointer['execution_status'] == 'RUNNING':
            return ['source_profile', 'publish_silver']
        return 'publish_silver'

    # Leave time after the two-hour container wait to persist/reconcile evidence.
    # Airflow's three task invocations and the catalog's three Spark attempts are
    # separate budgets. A transport retry does not allocate another Spark attempt.
    @task(retries=2, retry_delay=timedelta(seconds=30),
          execution_timeout=timedelta(hours=2, minutes=10), max_active_tis_per_dag=1)
    def source_profile(pointer):
        from airflow.exceptions import AirflowFailException
        from orchestration.pipeline import ProfileExecutionFailed, run_source_profile

        try:
            return run_source_profile(pointer, _spark_environment())
        except ProfileExecutionFailed as error:
            # Only a confirmed terminal profile failure suppresses Airflow retry.
            raise AirflowFailException(str(error)) from None

    @task(retries=2, retry_delay=timedelta(seconds=30),
          execution_timeout=timedelta(hours=2, minutes=10), max_active_tis_per_dag=1)
    def source_lineage(pointer):
        from airflow.exceptions import AirflowFailException
        from orchestration.pipeline import LineageExecutionFailed, run_source_lineage

        try:
            return run_source_lineage(pointer, _spark_environment())
        except LineageExecutionFailed as error:
            raise AirflowFailException(str(error)) from None

    @task(retries=2, retry_delay=timedelta(seconds=30),
          execution_timeout=timedelta(hours=2, minutes=10), max_active_tis_per_dag=1)
    def normalize_metadata(pointer):
        from airflow.exceptions import AirflowFailException
        from orchestration.pipeline import NormalizeExecutionFailed, run_normalize_metadata

        try:
            return run_normalize_metadata(pointer, _spark_environment())
        except NormalizeExecutionFailed as error:
            raise AirflowFailException(str(error)) from None

    @task(retries=2, retry_delay=timedelta(seconds=30),
          execution_timeout=timedelta(hours=2, minutes=10), max_active_tis_per_dag=1)
    def reconcile_documents(pointer):
        from airflow.exceptions import AirflowFailException
        from orchestration.pipeline import ReconcileExecutionFailed, run_reconcile_documents

        try:
            return run_reconcile_documents(pointer, _spark_environment())
        except ReconcileExecutionFailed as error:
            raise AirflowFailException(str(error)) from None

    @task(retries=2, retry_delay=timedelta(seconds=30),
          execution_timeout=timedelta(hours=2, minutes=10), max_active_tis_per_dag=1)
    def resolve_relationships(pointer):
        from airflow.exceptions import AirflowFailException
        from orchestration.pipeline import RelationshipExecutionFailed, run_resolve_relationships

        try:
            return run_resolve_relationships(pointer, _spark_environment())
        except RelationshipExecutionFailed as error:
            raise AirflowFailException(str(error)) from None

    @task(retries=2, retry_delay=timedelta(seconds=30),
          execution_timeout=timedelta(hours=2, minutes=10), max_active_tis_per_dag=1)
    def parse_documents(pointer):
        from airflow.exceptions import AirflowFailException

        if 'parse_mode' not in (get_current_context()['dag_run'].conf or {}):
            raise AirflowFailException('Cần truyền parse_mode là sample hoặc full.')
        from orchestration.pipeline import ParseExecutionFailed, run_parse_documents
        try:
            return run_parse_documents(pointer, _spark_environment())
        except ParseExecutionFailed as error:
            raise AirflowFailException(str(error)) from None

    # Reuse skips parsing. A failed producer must still block publication.
    @task(trigger_rule='none_failed_min_one_success')
    def publish_silver(prepared):
        from orchestration.pipeline import publish_silver as publish
        parsed = None
        if prepared['execution_status'] == 'RUNNING':
            parsed = get_current_context()['ti'].xcom_pull(task_ids='parse_documents')
        return publish(prepared, parsed)

    @task(max_active_tis_per_dag=1)
    def ensure_silver_projection(pointer):
        from orchestration.pipeline import ensure_silver_projection as project
        return project(pointer)

    prepared = prepare_silver(download_ingestion(plan_ingestion(pin_source(prepare()))))
    route = silver_path(prepared)
    profile = source_profile(prepared)
    route >> profile
    reconciled = reconcile_documents(normalize_metadata(source_lineage(profile)))
    relationships = resolve_relationships(reconciled)
    parsed = parse_documents(relationships)
    published = publish_silver(prepared)
    route >> published
    parsed >> published
    ensure_silver_projection(published)
