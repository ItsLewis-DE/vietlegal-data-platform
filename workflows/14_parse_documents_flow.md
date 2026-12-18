# Workflow · Parse Documents · P3-05

## 1. Overview

- **Purpose** · Spark chạy [parser P3-04](13_parse_artifacts_flow.md) trên từng văn bản đã chọn. Mỗi văn bản có một bản ghi theo dõi. Chỉ văn bản parse thành công mới có thêm kết quả chứa nội dung, điều khoản, bảng và vị trí ký tự.
- **Trigger** · [DAG bronze_to_silver](../orchestration/dags/bronze_to_silver.py#L111) xếp task sau [resolve_relationships](08_resolve_relationships_flow.md) để hai job Spark chạy lần lượt. Nếu không truyền `parse_mode`, Airflow bỏ qua task này.
- **Entry Point** · Task Airflow [parse_documents(pointer)](../orchestration/dags/bronze_to_silver.py#L113) gọi [run_parse_documents()](../orchestration/pipeline.py#L937). Trong container, [main()](../orchestration/jobs/parse_documents.py#L16) gọi [parse_documents(spark, request, store)](../silver/jobs/parse.py#L151).
- **Input** · Pointer từ P2-05 giữ `reconcile_stage_attempt_id` và các tham chiếu của P2-04. Task đọc `outputs.documents` từ checkpoint [reconcile_documents](07_reconcile_documents_flow.md). Chế độ `sample` dùng thêm danh sách ID từ P2-08.
- **Output** · Hai bộ Parquet, hồ sơ lượt chạy và pointer có `pipeline_status = PARSE_DOCUMENTS_COMPLETE`. Khi thành công, lượt `PARSE_DOCUMENTS` trong PostgreSQL là `SUCCEEDED`. Build và execution vẫn `RUNNING`.

### Đường dẫn đầu ra

Với bucket mặc định, `<attempt>` là `stage_attempt_id` của P3-05. Spark tự đặt tên file `part-*.parquet`.

| Đường dẫn | Nội dung và thời điểm ghi |
| --- | --- |
| `s3://silver/builds/<silver_build_id>/executions/<execution_id>/parse-documents/<attempt>/build_documents/shard_id=<n>/part-*.parquet` | Một dòng cho mỗi văn bản đã chọn, kể cả khi bỏ qua hoặc parse lỗi. |
| `s3://silver/builds/<silver_build_id>/executions/<execution_id>/parse-documents/<attempt>/parse_artifacts/shard_id=<n>/part-*.parquet` | Một dòng cho mỗi văn bản parse thành công. |
| `s3://ops/silver-parse-documents/<silver_build_id>/<execution_id>/<attempt>/request.json` | Airflow chốt đầu vào và cấu hình của lượt. |
| `s3://ops/silver-parse-documents/<silver_build_id>/<execution_id>/<attempt>/container.json` | Adapter lưu định danh container. |
| `s3://ops/silver-parse-documents/<silver_build_id>/<execution_id>/<attempt>/container-result.json` | Adapter lưu trạng thái cuối và exit code. |
| `s3://ops/silver-parse-documents/<silver_build_id>/<execution_id>/<attempt>/report.json` | Spark ghi thống kê và danh sách file sau khi kiểm tra. |
| `s3://ops/silver-parse-documents/<silver_build_id>/<execution_id>/<attempt>/completion.json` | Airflow công bố checkpoint sau khi xác minh kết quả. |
| `s3://ops/silver-parse-documents/<silver_build_id>/<execution_id>/<attempt>/failure.json` | Spark cố ghi nếu bắt được lỗi trong khối xử lý job. |
| `s3://ops/silver-parse-documents/<silver_build_id>/<execution_id>/<attempt>/attempt-failure.json` | Airflow ghi sau khi xác minh container thất bại và phân loại lỗi. |

Nếu dataset rỗng, Spark ghi file Parquet giữ schema ngay dưới thư mục dataset, bỏ cấp `shard_id=<n>/`.

### Cách chạy

Lần đầu triển khai, từ thư mục gốc dự án, build lại image Spark và Airflow rồi cập nhật các service Airflow.

```bash
docker compose build spark-client airflow-scheduler
docker compose up -d --no-build airflow-api airflow-scheduler airflow-dag-processor
```

| Cấu hình khi trigger DAG `bronze_to_silver` | Phạm vi |
|---|---|
| `{}` | Chạy luồng P2 hiện có. Airflow bỏ qua task parse. Dùng khi chưa có checkpoint P2-04 để tạo mẫu. |
| `{"parse_mode":"sample","sample_id":"sample-0123456789abcdefabcd"}` | Thay ID minh họa bằng tên thư mục do P2-08 tạo. Dùng cả dev và holdout. |
| `{"parse_mode":"full"}` | Xử lý toàn bộ `documents/`. Spark không cần mount hay đọc file mẫu. |

Chạy [P2-08](09_select_evaluation_sample_flow.md) độc lập trước khi dùng `sample`. Scheduler và Spark cần đọc được hai file `manifest.json` và `selection-report.json` trong `evaluation/manifests/<sample_id>/`. Hai file JSON mới được tạo với quyền 0644. Nếu chạy Compose từ thư mục khác, đặt `RAG_MANIFEST_HOST_DIR` thành đường dẫn tuyệt đối tới thư mục `manifests` trên máy Docker host.

## 2. Execution Flow

```mermaid
flowchart TD
    A["prepare_run kiểm tra cấu hình DAG"] --> B["prepare_build chốt phạm vi và phiên bản nếu bật parse"]
    B --> C["reconcile_documents tạo checkpoint P2-04"]
    C --> D["resolve_relationships chuyển tiếp pointer"]
    D --> E{"Có parse_mode?"}
    E -->|Không| F["Airflow bỏ qua task"]
    E -->|Có| G["Đọc build và kiểm tra lượt parse trước"]
    G --> H["Đối chiếu catalog và lấy inputs.documents"]
    C -.->|checkpoint| H
    H --> I["Lấy hoặc cấp attempt, đối chiếu request.json"]
    I --> J{"Attempt đã SUCCEEDED?"}
    J -->|Có| K["Xác minh completion.json đã lưu"]
    J -->|Chưa| L["Theo dõi container hoặc dùng kết quả Docker đã lưu"]
    L -->|Chạy job| M["Đối chiếu code, phiên bản, hash và schema Parquet"]
    M --> N{"Phạm vi?"}
    N -->|sample| O["Đọc lại manifest, lọc theo ID dev và holdout"]
    N -->|full| P["Chọn toàn bộ documents"]
    O --> Q["mapPartitions gọi parse_document cho từng dòng"]
    P --> Q
    Q --> R["Thống kê, ghi hai dataset và đọc lại để đối chiếu"]
    R --> S["Spark ghi report.json và thoát thành công"]
    S --> T["Airflow kiểm tra Docker, report và các file Parquet"]
    L -->|Đã có kết quả thành công| T
    T --> U["Ghi completion.json và đánh dấu attempt SUCCEEDED"]
    K --> V["Trả pointer qua XCom"]
    U --> V
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `prepare_run()`, `prepare_build()` | [pipeline.py](../orchestration/pipeline.py#L106) · [Chốt build](../orchestration/pipeline.py#L229) | Kiểm tra mode. Khi bật parse, đưa cấu hình, hash code và phiên bản thư viện vào định danh build. |
| 02 | `settings()`, `read_sample()` | [parse_report.py](../silver/parse_report.py#L94) · [Kiểm tra mẫu](../silver/parse_report.py#L68) | Kiểm tra repo, snapshot, split, ID duy nhất, hash manifest và hash lựa chọn. Mẫu có thể từ build khác cùng snapshot. |
| 03 | `parse_documents()` → `run_parse_documents()` | [DAG](../orchestration/dags/bronze_to_silver.py#L113) · [pipeline.py](../orchestration/pipeline.py#L937) | Đọc context, build và lượt gần nhất. Kiểm tra đường dẫn và lỗi cuối của lượt cũ. |
| 04 | `_completed_upstream()`, `load_inputs()` | [pipeline.py](../orchestration/pipeline.py#L762) · [parse_report.py](../silver/parse_report.py#L112) | So pointer với lượt RECONCILE thành công trong catalog, xác minh checkpoint và lấy riêng dataset documents. |
| 05 | `get_or_start_attempt()`, `load_request()` | [stage_attempts.py](../silver/stage_attempts.py#L44) · [parse_report.py](../silver/parse_report.py#L122) | Lấy lượt phù hợp, tạo request nếu cần, đối chiếu nội dung và SHA-256. |
| 06 | `load_completion()` hoặc `run_parse_container()` | [Checkpoint cũ](../silver/parse_report.py#L212) · [Adapter](../orchestration/spark_adapter.py#L67) | Lượt đã thành công chỉ kiểm tra checkpoint. Lượt đang chạy lưu request vào catalog rồi đối chiếu hoặc khởi chạy container. |
| 07 | `main()` | [parse_documents.py](../orchestration/jobs/parse_documents.py#L16) | Đối chiếu tham số CLI, request, nguồn P2-04, code, lxml và Spark. |
| 08 | `parse_documents()`, `select_documents()` | [parse.py](../silver/jobs/parse.py#L151) · [Chọn dòng](../silver/jobs/parse.py#L77) | Kiểm tra byte và schema, đọc đúng danh sách file. Với mẫu, đọc lại manifest rồi dùng broadcast left semi join để giữ các ID được chọn. |
| 09 | `parse_partition()` → `parse_document()` | [parse.py](../silver/jobs/parse.py#L62) · [artifacts.py](../silver/parser/artifacts.py#L67) | Đổi từng Row thành dict, gọi P3-04, tính shard và mã hóa các trường lồng nhau thành JSON. |
| 10 | `_summary()`, `_write_results()` | [Thống kê](../silver/jobs/parse.py#L96) · [Ghi và đọc lại](../silver/jobs/parse.py#L113) | Kiểm tra số dòng và số khóa phân biệt. So hai chiều theo `document_key`, `parse_artifact_id`, `shard_id` giữa các dòng parsed và artifact. |
| 11 | `dataset_evidence()`, `verify_counts()` | [lineage.py](../silver/jobs/lineage.py#L16) · [parse_report.py](../silver/parse_report.py#L170) | Lập danh sách file, đo kích thước, tính hash và kiểm tra tổng trước khi main ghi report. |
| 12 | `publish_completion()`, `mark_succeeded()` | [parse_report.py](../silver/parse_report.py#L184) · [pipeline.py](../orchestration/pipeline.py#L992) | Xác minh container, report, số liệu và byte đầu ra. Ghi checkpoint trước khi cập nhật catalog và trả pointer. |

## 4. Data Flow

| Function | Input | Output | Transformation |
| --- | --- | --- | --- |
| `load_inputs()` | Checkpoint P2-04 | `inputs.documents` | Lấy `prefix`, `row_count`, `schema`, `schema_sha256`, `files[]`. Mỗi file có `ref`, `size_bytes`, `sha256`. |
| `select_documents()` | DataFrame và request | `documents, expected` | Giữ `id`, `content_status`, `content_html`, `metadata_locator`, `content_locator`. Số dòng kỳ vọng lấy từ checkpoint hoặc số thành viên mẫu. |
| `parse_partition()` | Iterator dòng, context và config | Mỗi dòng sinh `shard_id`, `build`, `artifact`, `html_kind` | Tính số nguyên từ SHA-256 của `document_key` UTF-8 rồi lấy dư cho 16. |
| `_summary()` | Kết quả lưu tạm `DISK_ONLY` | `counts`, `error_counts`, `failed_by_html_kind` | Driver chỉ thu số liệu tổng hợp. Hai lần ghi dùng chung kết quả đã lưu tạm. |
| `_write_results()` | Kết quả và số lượng kỳ vọng | Hai DataFrame đọc lại | Ghi mọi bản ghi build và chỉ các artifact khác null. Khi đọc từng file đã chia shard, đặt `basePath` ở thư mục dataset để Spark khôi phục `shard_id`. |

### Các cột Parquet

- **`build_documents`** · `silver_build_id`, `snapshot_id`, `document_key`, `document_version_id`, `content_status`, `parse_artifact_id`, `parse_status`, `error_code`, `metadata_locator`, `content_locator`, `shard_id`.
- **`parse_artifacts`** · `document_key`, `parse_artifact_id`, `html_hash`, `pipeline_version`, `parser_spec_hash`, `status`, `structure_status`, `parser_version`, `structure_version`, `table_version`, `span_version`, `normalized_text`, `shard_id` và sáu cột chuỗi JSON gồm `blocks`, `components`, `nodes`, `mentions`, `tables`, `warnings`. Dùng `json.loads` để lấy lại danh sách. [Schema](../silver/jobs/parse.py#L24)

### Các key JSON

- **Nhóm build** · `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `build_request_ref`, `build_request_sha256`, `stage_attempt_id`, `attempt_no`, `upstream`. Trong `upstream.reconcile` có `stage_attempt_id`, `request_ref`, `request_sha256`, `checkpoint_ref`, `checkpoint_sha256`.
- **`request.json`** · Nhóm build và `record_version`, `stage` là `P3-05_PARSE_DOCUMENTS`, `silver_bucket`, `code`, `lxml_version`, `inputs`, `config`, `output_key`, `data_output_prefix`. Mỗi mục code có `path`, `sha256`.
- **`config`** · `stage`, `namespace`, `parse_mode`, `shard_count`, `parser_spec` gồm `pipeline_version`, `parser_spec_hash`. Chế độ mẫu thêm `sample` gồm `sample_id`, `manifest_sha256`, `selection_sha256`, `selected_count`. Danh sách ID vẫn ở manifest.
- **`container.json`** · `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`. **`container-result.json`** thêm `container_state`, `exit_code`. [Định danh Docker](../silver/profile_report.py#L81)
- **Nhóm báo cáo** · Nhóm build và `stage` là `PARSE_DOCUMENTS`, `request_sha256`, `status`.
- **`report.json`** · Nhóm báo cáo và `config`, `counts` gồm `selected`, `parsed`, `skipped`, `failed`, cùng `error_counts`, `failed_by_html_kind`, `outputs`, `performance`. Hai mục `outputs.build_documents` và `outputs.parse_artifacts` có cùng dạng hồ sơ dataset như `inputs.documents`. `performance` có `duration_seconds`, `documents_per_second`, `peak_memory_bytes`, `memory_scope` là `container` hoặc `python_driver`.
- **`completion.json`** · Nhóm báo cáo và `record_version`, `config`, `request_ref`, `container_id`, `exit_code`, `container_result_ref`, `container_result_sha256`, `report_ref`, `report_sha256`, `outputs`, `counts`.
- **`failure.json`** · Nhóm báo cáo và `error_code`, `retryable`, `exception_type`. **`attempt-failure.json`** dùng các key của `container-result.json` và thêm `container_result_ref`, `container_result_sha256`, `job_failure_ref`, `job_failure_sha256`, `error_code`, `retryable`. [Ghi lỗi lượt](../orchestration/pipeline.py#L667)

### Pointer trả qua XCom

Khi P3-05 thành công trên nhánh chạy các stage Silver, `run_parse_documents()` giữ các trường từ pointer P2-05, cập nhật thông tin của lượt hiện tại và thêm tham chiếu P3-05. Pointer có các trường sau. [Chuẩn bị pointer](../orchestration/pipeline.py#L984) · [Trả pointer](../orchestration/pipeline.py#L1001)

| Nhóm | Trường | Ý nghĩa |
| --- | --- | --- |
| DAG và Bronze | `request_root`, `bronze_run_id`, `airflow_dag_run_id` | Xác định context của DAG run và lần chạy Bronze. |
| Silver build | `silver_build_id`, `execution_id`, `build_request_ref`, `build_request_sha256`, `decision`, `execution_status` | Xác định build, execution, yêu cầu build và quyết định khi chuẩn bị Silver. |
| Lượt P3-05 hiện tại | `stage_attempt_id`, `attempt_no`, `spark_image` | ID, số thứ tự lượt parse và image Spark được chọn. |
| PROFILE | `profile_status`, `profile_request_ref`, `profile_request_sha256`, `profile_completion_ref`, `profile_completion_sha256`, `profile_stage_attempt_id`, `profile_attempt_no` | Trạng thái, request, checkpoint và ID lượt PROFILE được giữ lại từ các task trước. |
| LINEAGE | `lineage_status`, `lineage_request_ref`, `lineage_request_sha256`, `lineage_completion_ref`, `lineage_completion_sha256`, `lineage_stage_attempt_id` | Thông tin lượt LINEAGE được giữ lại để truy vết. |
| NORMALIZE | `normalize_status`, `normalize_request_ref`, `normalize_request_sha256`, `normalize_completion_ref`, `normalize_completion_sha256`, `normalize_stage_attempt_id` | Thông tin lượt chuẩn hóa metadata. |
| RECONCILE | `reconcile_status`, `reconcile_request_ref`, `reconcile_request_sha256`, `reconcile_completion_ref`, `reconcile_completion_sha256`, `reconcile_stage_attempt_id` | Thông tin lượt đối soát, được P3-05 dùng để xác định checkpoint `documents`. |
| RESOLVE RELATIONSHIPS | `relationships_status`, `relationships_request_ref`, `relationships_request_sha256`, `relationships_completion_ref`, `relationships_completion_sha256`, `relationships_stage_attempt_id` | Thông tin P2-05. ID lượt quan hệ được lưu vào `relationships_stage_attempt_id` trước khi `stage_attempt_id` được thay bằng ID lượt parse. |
| PARSE DOCUMENTS | `parse_status`, `parse_request_ref`, `parse_request_sha256`, `parse_completion_ref`, `parse_completion_sha256`, `pipeline_status` | `parse_status = SUCCEEDED`, `pipeline_status = PARSE_DOCUMENTS_COMPLETE`. Các trường còn lại trỏ đến request và checkpoint của lượt parse. |

`attempt_no` là số lượt **P3-05**, vì mỗi task ghi đè trường này. ID lượt của các stage trước được giữ trong các trường có tên stage. Riêng PROFILE còn có `profile_attempt_no`.

Các URI và SHA-256 là tham chiếu đến hồ sơ trên MinIO. Pointer không chứa trực tiếp `snapshot_id`, danh sách file Parquet, các dòng document hay artifact. `snapshot_id` được đọc từ build request. Bảng trên mô tả pointer khi task parse thực sự chạy và thành công. Nếu task bị Airflow bỏ qua hoặc DAG đi nhánh build đã công bố thì không có pointer thành công P3-05 này. [Pointer khởi tạo Silver](../orchestration/pipeline.py#L303) · [Pointer sau LINEAGE](../orchestration/pipeline.py#L556) · [Pointer sau P2-05](../orchestration/pipeline.py#L911)

#### Ví dụ đầy đủ pointer trả về

Ví dụ dưới đây minh họa một lượt P3-05 thành công, lần thử đầu tiên. Các UUID, URI và hash được tạo để minh họa, không trỏ đến dữ liệu chạy thật. Hash trong ví dụ có đủ 64 ký tự hex để dễ nhận biết định dạng.

```json
{
  "request_root": "orchestration/acb8f0fee54ce85c4fb2430a6c92a514ec7f17b94aedf03744168087df11b810",
  "bronze_run_id": "airflow-acb8f0fee54ce85c4fb2430a6c92a514",
  "airflow_dag_run_id": "manual__2026-12-16T10:00:00+00:00",
  "silver_build_id": "25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629",
  "execution_id": "11111111-1111-4111-8111-111111111111",
  "build_request_ref": "s3://ops/orchestration/acb8f0fee54ce85c4fb2430a6c92a514ec7f17b94aedf03744168087df11b810/silver/build-request.json",
  "build_request_sha256": "25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629",
  "decision": "BUILD",
  "execution_status": "RUNNING",
  "pipeline_status": "PARSE_DOCUMENTS_COMPLETE",
  "stage_attempt_id": "00000006-2222-4222-8222-222222222222",
  "attempt_no": 1,
  "spark_image": "rag-office-spark:4.1.1",
  "profile_status": "SUCCEEDED",
  "profile_request_ref": "s3://ops/silver-profile/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000001-2222-4222-8222-222222222222/request.json",
  "profile_request_sha256": "966c0b6e3bf86b9c522e932629826e39b50a2946fb6b78b04acc449a218a4741",
  "profile_completion_ref": "s3://ops/silver-profile/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000001-2222-4222-8222-222222222222/completion.json",
  "profile_completion_sha256": "d6670178bd0d1a03de631d6c6b19a3c632284d89a1535ae4462d1dd29dc16ed7",
  "profile_stage_attempt_id": "00000001-2222-4222-8222-222222222222",
  "profile_attempt_no": 1,
  "lineage_status": "SUCCEEDED",
  "lineage_request_ref": "s3://ops/silver-lineage/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000002-2222-4222-8222-222222222222/request.json",
  "lineage_request_sha256": "3552784d59b10acc2d4bf7efecd11f5b423094c35125db451ba9cca06eaaadf8",
  "lineage_completion_ref": "s3://ops/silver-lineage/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000002-2222-4222-8222-222222222222/completion.json",
  "lineage_completion_sha256": "94572589d64b6002bcabf15617301c0611f495a57bfa2e782e865a8954fba3f3",
  "lineage_stage_attempt_id": "00000002-2222-4222-8222-222222222222",
  "normalize_status": "SUCCEEDED",
  "normalize_request_ref": "s3://ops/silver-normalize-metadata/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000003-2222-4222-8222-222222222222/request.json",
  "normalize_request_sha256": "0c849cfc8a23a5ba41021125655c31281b1fc43d6d73bf04c88d1a88bdadcbdd",
  "normalize_completion_ref": "s3://ops/silver-normalize-metadata/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000003-2222-4222-8222-222222222222/completion.json",
  "normalize_completion_sha256": "b8ff30d4bd304c2e579f0202e01fd2244d12fba8a8c1e2c8baa4a98e9a5e0a9a",
  "normalize_stage_attempt_id": "00000003-2222-4222-8222-222222222222",
  "reconcile_status": "SUCCEEDED",
  "reconcile_request_ref": "s3://ops/silver-reconcile-documents/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000004-2222-4222-8222-222222222222/request.json",
  "reconcile_request_sha256": "dcb867628c9edc998f688fca24c4b9e1b602133a28bc300430422f0d8ff4b0d7",
  "reconcile_completion_ref": "s3://ops/silver-reconcile-documents/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000004-2222-4222-8222-222222222222/completion.json",
  "reconcile_completion_sha256": "238c42513423ced1a94724a07f94dfb38190ecf616d975759f82c6e7f08de5be",
  "reconcile_stage_attempt_id": "00000004-2222-4222-8222-222222222222",
  "relationships_status": "SUCCEEDED",
  "relationships_request_ref": "s3://ops/silver-resolve-relationships/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000005-2222-4222-8222-222222222222/request.json",
  "relationships_request_sha256": "15282b41e41d0ed56d885bb6fef53d18d4ba62e2a9dae5d653303ec5c7263770",
  "relationships_completion_ref": "s3://ops/silver-resolve-relationships/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000005-2222-4222-8222-222222222222/completion.json",
  "relationships_completion_sha256": "a4848c47ab9cafb2fdd7d21d47cab750d5bf7dcce1951c45ddc3fad7fd5ea80b",
  "relationships_stage_attempt_id": "00000005-2222-4222-8222-222222222222",
  "parse_status": "SUCCEEDED",
  "parse_request_ref": "s3://ops/silver-parse-documents/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000006-2222-4222-8222-222222222222/request.json",
  "parse_request_sha256": "2021b169b2720ed7bba5a2fca3080fe92e8b804a23fe1f459fbd6008b3d72175",
  "parse_completion_ref": "s3://ops/silver-parse-documents/25aaeaef1035dcbfcba14715dc64afcd1b3faa5ac5eb5549675cc552f4329629/11111111-1111-4111-8111-111111111111/00000006-2222-4222-8222-222222222222/completion.json",
  "parse_completion_sha256": "a8a8233f2b2ea8f2182dca8cb3c0ce52092acc4f78c1e1f8fa69480b8c1cfbf0"
}
```

Trong ví dụ, `stage_attempt_id` là lượt parse `00000006-...`. Trường `relationships_stage_attempt_id` giữ lại lượt P2-05 `00000005-...`, còn `reconcile_stage_attempt_id` là lượt P2-04 `00000004-...`.

`execution_status = RUNNING` là giá trị được truyền tiếp từ lúc chuẩn bị build, còn `parse_status = SUCCEEDED` cho biết riêng lượt parse đã thành công. `decision = BUILD` là quyết định minh họa lúc chuẩn bị Silver.

### Example Data

Theo [bốn dòng trong test Spark](../tests/test_parse_spark.py#L54), chế độ `full` cho kết quả sau.

| ID | Đầu vào | parse_status của dòng | error_code | Có artifact |
| --- | --- | --- | --- | --- |
| `001` | `<p>Điều 1. Nội dung.</p>` | `parsed` | null | Có |
| `002` | `content_conflict`, HTML null | `skipped` | `CONTENT_CONFLICT` | Không |
| `003` | `<p>&nbsp;</p>` | `failed` | `NO_CONTENT_BLOCKS` | Không |
| `004` | `<p>Khác</p>` | `parsed` | null | Có |

`build_documents` có 4 dòng, `parse_artifacts` có 2 dòng. Task vẫn có thể thành công vì tổng số dòng khớp và cả hai artifact đều liên kết đúng. Nếu mẫu chỉ chứa `001`, `002` thì hai dataset lần lượt có 2 và 1 dòng.

## 6. Error Handling

```mermaid
flowchart TD
    A["Spark xử lý một dòng"] --> B{"matched và HTML còn ký tự sau strip?"}
    B -->|Không| C["skipped · mã trạng thái viết hoa hoặc EMPTY_HTML"]
    B -->|Có| D["Gọi parser"]
    D -->|Parser trả lỗi, SpanError hoặc RecursionError| E["failed · giữ mã lỗi trong build_documents"]
    D -->|Thành công| F["parsed · ghi cả bản ghi build và artifact"]
    C --> G["Tiếp tục xử lý các dòng khác"]
    E --> G
    F --> G
    D -->|Ngoại lệ chưa xử lý làm Spark job thất bại| H["main cố ghi failure.json"]
    I["Sai code, phiên bản, dữ liệu mẫu, schema, hash hoặc số lượng trong job"] --> H
    J["Lỗi trước khối xử lý job hoặc ghi bằng chứng thất bại"] --> K["Có thể thiếu failure.json"]
```

```mermaid
flowchart TD
    A["Kiểm tra cấu hình lúc prepare_run"] -->|Sai mode hoặc sample_id| B["ValueError trước khi cấp lượt parse"]
    A -->|Hợp lệ và bật parse| C["Kiểm tra lượt gần nhất khi task bắt đầu"]
    C -->|Đã SUCCEEDED| D["Kiểm tra URI, SHA-256 và định danh checkpoint"]
    D -->|Khớp| E["Trả pointer, không chạy lại Spark"]
    C -->|Đã FAILED| W{"Lỗi cho phép thử lại và lượt dưới 3?"}
    W -->|Có| G
    W -->|Không| P
    O --> F{"retryable và attempt_no dưới 3?"}
    C -->|Chưa có lượt hoặc còn chạy| G["Cấp lượt đầu hoặc theo dõi lượt hiện tại"]
    G --> H{"Kết quả Docker?"}
    H -->|exited và mã 0| I["Xác minh report, số dòng và file đầu ra"]
    I -->|Khớp| J["Ghi checkpoint và đánh dấu SUCCEEDED"]
    J --> E
    H -->|dead hoặc mã khác 0| K{"Có failure.json hợp lệ?"}
    K -->|Có| L["Dùng error_code trong file"]
    K -->|Thiếu và exited 75| M["PARSE_DOCUMENTS_TEMPORARY_IO_ERROR"]
    K -->|Thiếu, trường hợp khác| N["PARSE_DOCUMENTS_UNKNOWN_ERROR"]
    L --> O["Ghi attempt-failure.json và đánh dấu lượt FAILED"]
    M --> O
    N --> O
    F -->|Không| P["Đánh dấu execution và build FAILED"]
    P --> Q["AirflowFailException dừng retry tự động"]
    F -->|Có| R{"Airflow còn retry? Tối đa 2 lần sau lần đầu"}
    R -->|Có, chờ 30 giây| S["Chạy lại task, cấp lượt mới nếu lượt cũ FAILED và còn ngân sách"]
    S --> C
    R -->|Hết| T["Task lỗi, không tự cấp thêm lượt"]
    G -->|Lỗi đọc request hoặc checkpoint nguồn| U
    H -->|Timeout hoặc mất phản hồi| U["Ngoại lệ, chưa ghi nhận thêm lượt FAILED"]
    K -->|File có nhưng sai định danh| U
    D -->|Sai checkpoint| U
    I -->|Sai bằng chứng| U
    U --> R
```
