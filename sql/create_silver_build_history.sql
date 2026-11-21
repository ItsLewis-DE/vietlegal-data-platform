BEGIN;

DO $$
BEGIN
    IF current_user <> 'rag_silver' THEN
        RAISE EXCEPTION 'Run this script as rag_silver';
    END IF;
END $$;

CREATE TABLE catalog.silver_builds (
    silver_build_id TEXT PRIMARY KEY CHECK (btrim(silver_build_id) <> ''),
    snapshot_id TEXT NOT NULL CHECK (btrim(snapshot_id) <> ''),
    transform_spec_hash TEXT NOT NULL CHECK (transform_spec_hash ~ '^[0-9a-f]{64}$'),
    input_fingerprint TEXT NOT NULL CHECK (input_fingerprint ~ '^[0-9a-f]{64}$'),
    bronze_run_id TEXT NOT NULL CHECK (btrim(bronze_run_id) <> ''),
    file_checks_ref TEXT NOT NULL CHECK (btrim(file_checks_ref) <> ''),
    file_checks_sha256 TEXT NOT NULL CHECK (file_checks_sha256 ~ '^[0-9a-f]{64}$'),
    plan_ref TEXT NOT NULL CHECK (btrim(plan_ref) <> ''),
    plan_sha256 TEXT NOT NULL CHECK (plan_sha256 ~ '^[0-9a-f]{64}$'),
    source_lock_sha256 TEXT NOT NULL CHECK (source_lock_sha256 ~ '^[0-9a-f]{64}$'),
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    current_execution_id UUID,
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    error_code TEXT CHECK (error_code IS NULL OR btrim(error_code) <> ''),
    error_ref TEXT CHECK (error_ref IS NULL OR btrim(error_ref) <> ''),
    silver_manifest_ref TEXT CHECK (silver_manifest_ref IS NULL OR btrim(silver_manifest_ref) <> ''),
    silver_manifest_sha256 TEXT CHECK (silver_manifest_sha256 ~ '^[0-9a-f]{64}$'),
    quality_report_ref TEXT CHECK (quality_report_ref IS NULL OR btrim(quality_report_ref) <> ''),
    projection_status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (projection_status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED')),
    projection_error_ref TEXT CHECK (projection_error_ref IS NULL OR btrim(projection_error_ref) <> ''),
    projection_updated_at TIMESTAMPTZ,
    UNIQUE (snapshot_id, transform_spec_hash),
    CHECK ((status = 'RUNNING') = (finished_at IS NULL)),
    CHECK (finished_at IS NULL OR finished_at >= started_at),
    CHECK ((status = 'FAILED') = (error_code IS NOT NULL)),
    CHECK (status = 'FAILED' OR error_ref IS NULL),
    CHECK (
        (status = 'SUCCEEDED' AND silver_manifest_ref IS NOT NULL AND silver_manifest_sha256 IS NOT NULL)
        OR (status <> 'SUCCEEDED' AND silver_manifest_ref IS NULL AND silver_manifest_sha256 IS NULL)
    ),
    CHECK (projection_status = 'PENDING' OR status = 'SUCCEEDED'),
    CHECK ((projection_status = 'FAILED') = (projection_error_ref IS NOT NULL))
);

CREATE TABLE catalog.transform_runs (
    execution_id UUID PRIMARY KEY,
    silver_build_id TEXT NOT NULL REFERENCES catalog.silver_builds(silver_build_id),
    bronze_run_id TEXT NOT NULL CHECK (btrim(bronze_run_id) <> ''),
    file_checks_ref TEXT NOT NULL CHECK (btrim(file_checks_ref) <> ''),
    file_checks_sha256 TEXT NOT NULL CHECK (file_checks_sha256 ~ '^[0-9a-f]{64}$'),
    plan_ref TEXT NOT NULL CHECK (btrim(plan_ref) <> ''),
    plan_sha256 TEXT NOT NULL CHECK (plan_sha256 ~ '^[0-9a-f]{64}$'),
    source_lock_sha256 TEXT NOT NULL CHECK (source_lock_sha256 ~ '^[0-9a-f]{64}$'),
    verification_report_ref TEXT NOT NULL CHECK (btrim(verification_report_ref) <> ''),
    verification_report_sha256 TEXT NOT NULL CHECK (verification_report_sha256 ~ '^[0-9a-f]{64}$'),
    airflow_dag_run_id TEXT CHECK (airflow_dag_run_id IS NULL OR btrim(airflow_dag_run_id) <> ''),
    output_prefix TEXT CHECK (output_prefix IS NULL OR btrim(output_prefix) <> ''),
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'REUSED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    error_code TEXT CHECK (error_code IS NULL OR btrim(error_code) <> ''),
    error_ref TEXT CHECK (error_ref IS NULL OR btrim(error_ref) <> ''),
    silver_manifest_ref TEXT CHECK (silver_manifest_ref IS NULL OR btrim(silver_manifest_ref) <> ''),
    silver_manifest_sha256 TEXT CHECK (silver_manifest_sha256 ~ '^[0-9a-f]{64}$'),
    quality_report_ref TEXT CHECK (quality_report_ref IS NULL OR btrim(quality_report_ref) <> ''),
    UNIQUE (silver_build_id, execution_id),
    CHECK ((status = 'RUNNING') = (finished_at IS NULL)),
    CHECK (finished_at IS NULL OR finished_at >= started_at),
    CHECK ((status = 'FAILED') = (error_code IS NOT NULL)),
    CHECK (status = 'FAILED' OR error_ref IS NULL),
    CHECK (
        (status IN ('SUCCEEDED', 'REUSED') AND silver_manifest_ref IS NOT NULL AND silver_manifest_sha256 IS NOT NULL)
        OR (status IN ('RUNNING', 'FAILED') AND silver_manifest_ref IS NULL AND silver_manifest_sha256 IS NULL)
    )
);

CREATE TABLE catalog.stage_attempts (
    stage_attempt_id UUID PRIMARY KEY,
    execution_id UUID NOT NULL REFERENCES catalog.transform_runs(execution_id),
    stage TEXT NOT NULL CHECK (btrim(stage) <> ''),
    attempt_no INTEGER NOT NULL CHECK (attempt_no > 0),
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    output_prefix TEXT NOT NULL CHECK (btrim(output_prefix) <> ''),
    request_ref TEXT CHECK (request_ref IS NULL OR btrim(request_ref) <> ''),
    request_sha256 TEXT CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    checkpoint_ref TEXT CHECK (checkpoint_ref IS NULL OR btrim(checkpoint_ref) <> ''),
    checkpoint_sha256 TEXT CHECK (checkpoint_sha256 ~ '^[0-9a-f]{64}$'),
    error_code TEXT CHECK (error_code IS NULL OR btrim(error_code) <> ''),
    error_ref TEXT CHECK (error_ref IS NULL OR btrim(error_ref) <> ''),
    retryable BOOLEAN,
    UNIQUE (execution_id, stage, attempt_no),
    CHECK ((status = 'RUNNING') = (finished_at IS NULL)),
    CHECK (finished_at IS NULL OR finished_at >= started_at),
    -- An attempt can be allocated before its request has been published.
    CHECK ((request_ref IS NULL) = (request_sha256 IS NULL)),
    CHECK ((status = 'SUCCEEDED') = (checkpoint_ref IS NOT NULL)),
    CHECK ((checkpoint_ref IS NULL) = (checkpoint_sha256 IS NULL)),
    CHECK (status <> 'SUCCEEDED' OR request_ref IS NOT NULL),
    CHECK ((status = 'FAILED') = (error_code IS NOT NULL)),
    CHECK ((status = 'FAILED') = (error_ref IS NOT NULL)),
    CHECK ((status = 'FAILED') = (retryable IS NOT NULL))
);

CREATE UNIQUE INDEX stage_attempts_one_running_idx
    ON catalog.stage_attempts (execution_id, stage) WHERE status = 'RUNNING';

-- A build cannot accidentally point to an execution of another build.
ALTER TABLE catalog.silver_builds ADD CONSTRAINT silver_builds_current_execution_fk
    FOREIGN KEY (silver_build_id, current_execution_id)
    REFERENCES catalog.transform_runs(silver_build_id, execution_id);

CREATE INDEX transform_runs_build_started_idx
    ON catalog.transform_runs (silver_build_id, started_at, execution_id);
CREATE INDEX transform_runs_airflow_idx
    ON catalog.transform_runs (airflow_dag_run_id) WHERE airflow_dag_run_id IS NOT NULL;
CREATE INDEX silver_builds_status_idx ON catalog.silver_builds (status);

COMMIT;
