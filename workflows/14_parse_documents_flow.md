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

[Airflow giữ pointer của P2-05](../orchestration/pipeline.py#L978), lưu ID lượt cũ vào `relationships_stage_attempt_id`, cập nhật `stage_attempt_id`, `attempt_no`, `spark_image` cho P3-05 và trả thêm `parse_request_ref`, `parse_request_sha256`, `parse_completion_ref`, `parse_completion_sha256`, `parse_status = SUCCEEDED`, `pipeline_status = PARSE_DOCUMENTS_COMPLETE`.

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
