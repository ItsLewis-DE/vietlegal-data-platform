from datetime import datetime, timedelta, timezone
from airflow.sdk import DAG, task, get_current_context
from orchestration.spark_adapter import spark_task

with DAG(
    dag_id='bronze_to_silver', start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None, catchup=False, max_active_runs=1,
    default_args={'retries': 2, 'retry_delay': timedelta(seconds=30)},
    tags=['bronze', 'silver', 'source-profile'],
    doc_md='Bronze → sequential config profiling in one Spark container. Profile completion does not publish a Silver corpus.',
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
        from orchestration.pipeline import catalog_decision
        result = catalog_decision(pointer)
        print('Metadata prepared:', result)
        return result

    @task(trigger_rule='all_done', retries=0)
    def check_profile(prepared):
        from orchestration.pipeline import finish_profile
        return finish_profile(prepared)

    prepared = prepare_silver(download_ingestion(plan_ingestion(pin_source(prepare()))))
    profile = spark_task(
        task_id='source_profile', job_path='/opt/spark/jobs/profile.py',
        request_ref="{{ ti.xcom_pull(task_ids='prepare_silver')['profile_request_ref'] }}",
        execution_id="{{ ti.xcom_pull(task_ids='prepare_silver')['execution_id'] }}",
        image="{{ ti.xcom_pull(task_ids='prepare_silver')['spark_image'] }}",
        minio_conn_id='minio_silver',
    ) #Chạy dockeroperator job
    checked = check_profile(prepared)
    prepared >> profile >> checked
