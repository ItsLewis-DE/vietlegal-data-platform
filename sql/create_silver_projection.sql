-- Run once as rag_silver after create_silver_build_history.sql.
BEGIN;

DO $$
BEGIN
    IF current_user <> 'rag_silver' THEN
        RAISE EXCEPTION 'Run this script as rag_silver';
    END IF;
END $$;

-- Full reconciled catalog, including documents outside a parse sample.
CREATE TABLE catalog.documents (
    silver_build_id TEXT NOT NULL REFERENCES catalog.silver_builds,
    document_key TEXT NOT NULL,
    source_doc_id TEXT NOT NULL CHECK (btrim(source_doc_id) <> ''),
    title TEXT,
    so_ky_hieu TEXT,
    loai_van_ban TEXT,
    nguon_thu_thap TEXT,
    nganh TEXT,
    linh_vuc TEXT,
    co_quan_ban_hanh TEXT,
    chuc_danh TEXT,
    nguoi_ky TEXT,
    pham_vi TEXT,
    thong_tin_ap_dung TEXT,
    tinh_trang_hieu_luc TEXT,
    ngay_ban_hanh DATE,
    ngay_ban_hanh_raw TEXT,
    ngay_ban_hanh_status TEXT NOT NULL,
    ngay_co_hieu_luc DATE,
    ngay_co_hieu_luc_raw TEXT,
    ngay_co_hieu_luc_status TEXT NOT NULL,
    ngay_het_hieu_luc DATE,
    ngay_het_hieu_luc_raw TEXT,
    ngay_het_hieu_luc_status TEXT NOT NULL,
    ngay_dang_cong_bao DATE,
    ngay_dang_cong_bao_raw TEXT,
    ngay_dang_cong_bao_status TEXT NOT NULL,
    content_status TEXT NOT NULL CHECK (content_status IN
        ('matched', 'missing_content_in_snapshot', 'content_conflict')),
    metadata_locator JSONB NOT NULL,
    PRIMARY KEY (silver_build_id, document_key),
    UNIQUE (silver_build_id, source_doc_id)
);
CREATE INDEX documents_number_idx ON catalog.documents (silver_build_id, so_ky_hieu);

-- Versions and nodes are immutable and may be shared across builds.
CREATE TABLE catalog.document_versions (
    document_version_id TEXT PRIMARY KEY CHECK (document_version_id ~ '^[0-9a-f]{64}$'),
    document_key TEXT NOT NULL,
    metadata_hash TEXT NOT NULL CHECK (metadata_hash ~ '^[0-9a-f]{64}$'),
    metadata_hash_version TEXT NOT NULL,
    html_hash TEXT CHECK (html_hash ~ '^[0-9a-f]{64}$'),
    content_status TEXT NOT NULL CHECK (content_status IN
        ('matched', 'missing_content_in_snapshot', 'content_conflict')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (document_key, document_version_id)
);

-- Load the selected keys first so documents outside the sample need no version.
CREATE TABLE catalog.build_documents (
    silver_build_id TEXT NOT NULL REFERENCES catalog.silver_builds,
    document_key TEXT NOT NULL,
    document_version_id TEXT NOT NULL,
    parse_artifact_id TEXT CHECK (parse_artifact_id ~ '^[0-9a-f]{64}$'),
    parse_status TEXT NOT NULL CHECK (parse_status IN ('parsed', 'skipped', 'failed')),
    error_code TEXT,
    metadata_locator JSONB NOT NULL,
    content_locator JSONB,
    PRIMARY KEY (silver_build_id, document_key),
    FOREIGN KEY (silver_build_id, document_key)
        REFERENCES catalog.documents DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (document_key, document_version_id)
        REFERENCES catalog.document_versions (document_key, document_version_id)
        DEFERRABLE INITIALLY DEFERRED,
    CHECK ((parse_status = 'parsed') = (parse_artifact_id IS NOT NULL)),
    CHECK ((parse_status = 'parsed') = (error_code IS NULL))
);
CREATE INDEX build_documents_artifact_idx ON catalog.build_documents (parse_artifact_id)
    WHERE parse_artifact_id IS NOT NULL;

CREATE TABLE catalog.document_nodes (
    parse_artifact_id TEXT NOT NULL CHECK (parse_artifact_id ~ '^[0-9a-f]{64}$'),
    node_id TEXT NOT NULL,
    component_id TEXT NOT NULL,
    component_type TEXT NOT NULL,
    component_title TEXT NOT NULL,
    parent_id TEXT NOT NULL,
    node_type TEXT NOT NULL,
    label TEXT NOT NULL,
    dom_path TEXT NOT NULL,
    source_spans JSONB NOT NULL CHECK (jsonb_typeof(source_spans) = 'array'),
    PRIMARY KEY (parse_artifact_id, node_id)
);
CREATE INDEX document_nodes_parent_idx ON catalog.document_nodes (parse_artifact_id, parent_id);

CREATE TABLE catalog.document_relationships (
    silver_build_id TEXT NOT NULL REFERENCES catalog.silver_builds,
    doc_id TEXT NOT NULL,
    relationship TEXT NOT NULL,
    other_doc_id TEXT NOT NULL,
    locator_hash TEXT NOT NULL CHECK (locator_hash ~ '^[0-9a-f]{64}$'),
    source_locator JSONB NOT NULL,
    occurrence_count BIGINT NOT NULL CHECK (occurrence_count > 0),
    source_catalog_id TEXT,
    target_catalog_id TEXT,
    source_resolution TEXT NOT NULL CHECK (source_resolution IN
        ('resolved', 'blocked_by_metadata_conflict', 'outside_catalog')),
    target_resolution TEXT NOT NULL CHECK (target_resolution IN
        ('resolved', 'blocked_by_metadata_conflict', 'outside_catalog')),
    target_sample_status TEXT NOT NULL,
    PRIMARY KEY (silver_build_id, doc_id, relationship, other_doc_id, locator_hash),
    FOREIGN KEY (silver_build_id, source_catalog_id)
        REFERENCES catalog.documents (silver_build_id, source_doc_id),
    FOREIGN KEY (silver_build_id, target_catalog_id)
        REFERENCES catalog.documents (silver_build_id, source_doc_id),
    CHECK ((source_resolution = 'resolved') = (source_catalog_id IS NOT NULL)),
    CHECK ((target_resolution = 'resolved') = (target_catalog_id IS NOT NULL)),
    CHECK (source_catalog_id = doc_id),
    CHECK (target_catalog_id = other_doc_id)
);
CREATE INDEX document_relationships_target_idx
    ON catalog.document_relationships (silver_build_id, other_doc_id);

COMMIT;
