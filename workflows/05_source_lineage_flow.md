# Workflow: Gắn dấu vết nguồn cho từng dòng

## 1. Overview

- **Purpose** · Dùng Spark gắn `source_locator` vào từng dòng Bronze, giữ nguyên các dòng lặp và ghi thêm bảng đếm số lần xuất hiện của mỗi locator.
- **Trigger** · Task `source_profile` thành công và trả `SOURCE_PROFILE_COMPLETE`. [Luồng PROFILE](04_source_profile_flow.md)
- **Entry Point** · Task `source_lineage(pointer)` gọi `run_source_lineage()`. [DAG bronze_to_silver](../orchestration/dags/bronze_to_silver.py#L66)
- **Input** · Pointer từ PROFILE mang ID build và execution, ref và SHA-256 của build request, PROFILE request và PROFILE checkpoint. LINEAGE đối chiếu những thông tin đó với PostgreSQL và MinIO. Spark đọc Parquet ở Bronze theo `inputs[<config>][0].ref` được chép từ build request vào LINEAGE request. [Chuẩn bị lượt LINEAGE](../orchestration/pipeline.py#L477) · [Đọc Parquet](../silver/jobs/lineage.py#L39)
- **Output** · Sáu bộ Parquet trong bucket `silver`, hồ sơ JSON trong `ops`, trạng thái lượt LINEAGE trong PostgreSQL và pointer cho `normalize_metadata`. [Ghi dữ liệu LINEAGE](../silver/jobs/lineage.py#L39) · [Trả pointer](../orchestration/pipeline.py#L542)

### Pointer trả cho `normalize_metadata`

Khi LINEAGE thành công, pointer gồm các trường sau. [Chuẩn bị pointer LINEAGE](../orchestration/pipeline.py#L526) · [Trả kết quả thành công](../orchestration/pipeline.py#L542)

| Trường | So với pointer từ `source_profile` |
| --- | --- |
| `request_root`, `bronze_run_id`, `airflow_dag_run_id` | Giữ lại thông tin DAG run và Bronze run. |
| `silver_build_id`, `execution_id`, `build_request_ref`, `build_request_sha256` | Giữ lại định danh build, execution và thông tin build request. |
| `decision`, `execution_status` | Giữ lại quyết định và trạng thái execution đã nhận từ `prepare_silver`. |
| `profile_status`, `profile_request_ref`, `profile_request_sha256`, `profile_completion_ref`, `profile_completion_sha256` | Giữ lại trạng thái, request và checkpoint của PROFILE. |
| `profile_stage_attempt_id`, `profile_attempt_no` | **Thêm mới** để lưu ID và số thứ tự của lượt PROFILE đã bàn giao. |
| `stage_attempt_id`, `attempt_no` | **Cập nhật** sang ID và số thứ tự của lượt LINEAGE. Trước đó hai trường này chỉ lượt PROFILE. |
| `lineage_status` | **Thêm mới** với giá trị `SUCCEEDED` khi LINEAGE thành công. |
| `lineage_request_ref`, `lineage_request_sha256` | **Thêm mới** để chỉ đến `request.json` của lượt LINEAGE và SHA-256 của file đó. |
| `lineage_completion_ref`, `lineage_completion_sha256` | **Thêm mới** để chỉ đến `completion.json` của lượt LINEAGE và SHA-256 của file đó. |
| `spark_image` | Được gán lại từ build request, là image đã chốt cho build. |
| `pipeline_status` | **Cập nhật** từ `SOURCE_PROFILE_COMPLETE` thành `SOURCE_LINEAGE_COMPLETE`. |

### Đường dẫn và cột của các bộ Parquet

Với bucket mặc định `silver`, các đường dẫn dưới đây nối sau `s3://silver/builds/<silver_build_id>/executions/<execution_id>/lineage/<lineage_attempt_id>/`. Mỗi đường dẫn là một thư mục chứa các tệp Parquet do Spark tạo. Tên từng tệp nằm trong `report.json` và `completion.json`.

| Đường dẫn tương đối | Cột trong Parquet |
| --- | --- |
| `rows/metadata/` | Tất cả cột của Parquet metadata nguồn và `source_locator`. |
| `rows/content/` | Tất cả cột của Parquet content nguồn và `source_locator`. |
| `rows/relationships/` | Tất cả cột của Parquet relationships nguồn và `source_locator`. |
| `occurrences/metadata/` | `source_locator`, `occurrence_count`. |
| `occurrences/content/` | `source_locator`, `occurrence_count`. |
| `occurrences/relationships/` | `source_locator`, `occurrence_count`. |

- **`source_locator`** · Struct có `object_ref`, `object_sha256`, `source_path`, `config`, `split`, `snapshot_id`, `bronze_run_id`, `source_id`, `source_keys`, `row_hash`, `row_hash_version`.
- **`source_locator.source_keys`** · Với metadata và content, struct có `id`. Với relationships, struct có `doc_id`, `other_doc_id`, `relationship`.
- **`source_locator.source_id`** · Lấy từ cột `id` đối với metadata và content. Với relationships, giá trị là `null`.
- **`source_locator.row_hash`** · SHA-256 của JSON Spark gồm phiên bản thuật toán, schema và giá trị của mọi cột nguồn. Code sắp cột theo tên và giữ giá trị `null`. `row_hash_version` là `spark-json-source-row-v1`. [Tính hash và gắn locator](../silver/lineage.py#L77)
- **`occurrence_count`** · Số dòng có cùng toàn bộ `source_locator`. Nếu hai dòng nguồn giống nhau trong cùng một tệp, `rows` vẫn có hai dòng, còn `occurrences` có một dòng cho locator đó với `occurrence_count = 2`. [Đếm số lần xuất hiện](../silver/jobs/lineage.py#L62)

### Đường dẫn và các key của hồ sơ JSON

Với bucket mặc định `ops`, bảy file JSON dưới đây nằm trong `s3://ops/silver-lineage/<silver_build_id>/<execution_id>/<lineage_attempt_id>/`. Ký hiệu `[]` chỉ một phần tử trong danh sách.

#### `request.json`

Airflow ghi yêu cầu của lượt LINEAGE sau khi xác minh PROFILE thuộc đúng execution, build và bộ file Bronze. [Mã tạo request](../orchestration/pipeline.py#L492) · [Mã xác minh PROFILE](../silver/lineage_report.py#L60)

- **Key cấp ngoài** · `record_version`, `stage`, `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `bronze_run_id`, `bronze_bucket`, `silver_bucket`, `inputs`, `code`, `dependencies`, `spark_version`, `spark_image`, `build_request_ref`, `build_request_sha256`, `profile_stage_attempt_id`, `profile_request_ref`, `profile_request_sha256`, `profile_completion_ref`, `profile_completion_sha256`, `stage_attempt_id`, `attempt_no`, `config`, `output_key`, `data_output_prefix`.
- **`inputs`** · `metadata`, `content`, `relationships`. Mỗi nhóm là danh sách có các mục gồm `ref`, `config`, `split`, `source_path`, `sha256`, `size_bytes`, `source_reported_schema`, `source_reported_num_rows`. Mỗi mục trong `source_reported_schema[]` có `name` và `dtype`, cùng key bổ sung nếu có trong dataset card. [Tạo inputs](../orchestration/pipeline.py#L224) · [Lấy schema nguồn](../bronze/plan.py#L119)
- **`code`** · `profile`, `profile_errors`, `report_io`, `entrypoint`, `lineage`, `lineage_job`, `lineage_io`, `lineage_entrypoint`, `normalize`, `normalize_job`, `normalize_io`, `normalize_entrypoint`, `reconcile_checks`, `reconcile_job`, `reconcile_io`, `reconcile_entrypoint`, `spark_adapter`, `spark_defaults`, `identity`, `catalog`, `stage_catalog`, `lookup`, `orchestration`. Mỗi mục có `path` và `sha256`. [Danh sách mã nguồn](../orchestration/pipeline.py#L193) · [Các phần của RECONCILE](../silver/reconcile_report.py#L22)
- **`config`** · `stage`, `row_hash_version`, `payload`, `preserve_occurrences`, `canonical_json`. Trong `canonical_json` có `ignoreNullFields`, `timeZone`. [Cấu hình LINEAGE](../silver/lineage.py#L29)
- **`dependencies`** · `rag-office`, `boto3`, `psycopg2-binary`, `pyspark`. [Phiên bản thư viện](../orchestration/pipeline.py#L220)

#### `container.json`

Airflow ghi thông tin của container `rag-silver-lineage-<lineage_attempt_id>` khi đã tìm hoặc tạo được container tương ứng. [Ghi hồ sơ container](../orchestration/spark_adapter.py#L106) · [Các trường nhận diện](../silver/profile_report.py#L81)

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`.

#### `container-result.json`

Airflow ghi khi Docker báo container ở trạng thái `exited` hoặc `dead`. [Ghi kết quả Docker](../orchestration/spark_adapter.py#L131)

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`, `container_state`, `exit_code`.

#### `report.json`

Spark ghi một báo cáo chung sau khi đã ghi và kiểm tra kết quả của cả ba nhóm nguồn. [Ghi báo cáo](../orchestration/jobs/source_lineage.py#L39) · [Dựng số liệu và danh sách tệp](../silver/jobs/lineage.py#L15)

- **Key cấp ngoài** · `silver_build_id`, `execution_id`, `stage_attempt_id`, `input_fingerprint`, `request_sha256`, `stage`, `status`, `inputs`, `config`, `configs`. `inputs` và `config` có các key như trong `request.json`.
- **`configs`** · `metadata`, `content`, `relationships`. Trong mỗi nhóm có `source_rows`, `output_rows`, `locator_groups`, `occurrence_sum`, `duplicate_occurrences`, `rows`, `occurrences`.
- **`configs.<config>.rows` và `configs.<config>.occurrences`** · Mỗi mục có `prefix`, `row_count`, `schema`, `schema_sha256`, `files`. Mỗi mục trong `files[]` có `ref`, `size_bytes`, `sha256`. `schema` gồm `type`, `fields`, mỗi mục trong `fields[]` có `name`, `type`, `nullable`, `metadata`. Struct `source_locator` và `source_keys` có schema lồng nhau.
- **Đối chiếu số liệu** · `source_rows = output_rows = occurrence_sum`. `duplicate_occurrences = output_rows - locator_groups`. `rows.row_count` bằng `output_rows` và `occurrences.row_count` bằng `locator_groups`. [Xác minh báo cáo](../silver/lineage_report.py#L107)

#### `completion.json`

Airflow ghi sau khi xác nhận Docker kết thúc thành công và kiểm tra báo cáo. Bước kiểm tra đọc lại từng Parquet được liệt kê để đối chiếu số byte và SHA-256. PostgreSQL lưu ref và hash của checkpoint này khi cập nhật lượt LINEAGE thành `SUCCEEDED`. [Xác minh dữ liệu và dựng checkpoint](../silver/lineage_report.py#L107) · [Cập nhật lượt LINEAGE](../orchestration/pipeline.py#L542)

- **Key cấp ngoài** · `record_version`, `stage`, `status`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `attempt_no`, `snapshot_id`, `input_fingerprint`, `profile_completion_ref`, `profile_completion_sha256`, `build_request_ref`, `build_request_sha256`, `spark_image`, `spark_version`, `request_ref`, `request_sha256`, `code_sha256`, `config_sha256`, `dependencies_sha256`, `container_id`, `exit_code`, `container_result_ref`, `container_result_sha256`, `report_ref`, `report_sha256`, `outputs`.
- **`outputs`** · `metadata`, `content`, `relationships`. Mỗi nhóm có `rows` và `occurrences`, mỗi mục gồm `prefix`, `row_count`, `schema`, `schema_sha256`, `files`. Mỗi mục trong `files[]` có `ref`, `size_bytes`, `sha256`. Các mục này được lấy từ `report.json`.

#### `failure.json`

Job Spark ghi khi bắt được ngoại lệ trong phần khởi tạo Spark, xử lý dữ liệu hoặc ghi báo cáo. [Ghi lỗi Spark](../orchestration/jobs/source_lineage.py#L46)

- `silver_build_id`, `execution_id`, `stage_attempt_id`, `input_fingerprint`, `request_sha256`, `stage`, `status`, `error_code`, `retryable`, `exception_type`.

#### `attempt-failure.json`

Airflow ghi sau khi xác minh kết quả Docker thất bại và phân loại lỗi. Sau đó Airflow đánh dấu lượt LINEAGE là `FAILED` trong PostgreSQL. [Ghi hồ sơ lỗi của lượt](../orchestration/pipeline.py#L552)

- **Key cấp ngoài** · `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`, `container_state`, `exit_code`, `container_result_ref`, `container_result_sha256`, `job_failure_ref`, `job_failure_sha256`, `job_failure`, `error_code`, `retryable`.
- **`job_failure`** · Chứa toàn bộ JSON trong `failure.json` khi file tồn tại và hợp lệ. Nếu thiếu file, `job_failure_ref`, `job_failure_sha256` và `job_failure` đều là `null`, còn `error_code` là `SOURCE_LINEAGE_UNKNOWN_ERROR`.

## 2. Execution Flow

```mermaid
flowchart TD
    A["source_lineage nhận pointer từ source_profile"] --> B["Đối chiếu build request, xem lượt LINEAGE gần nhất"]
    B -->|Đã xác nhận lỗi cuối| X["Hoàn tất đánh dấu execution và build FAILED"]
    B -->|Có thể tiếp tục| C["Đối chiếu PROFILE trong PostgreSQL và xác minh checkpoint PROFILE"]
    C --> D{"Chọn lượt LINEAGE"}
    D -->|Đã SUCCEEDED| E["Xác minh request, hồ sơ Docker, báo cáo và checkpoint LINEAGE"]
    D -->|Đang RUNNING| F["Dùng lại lượt và request của LINEAGE"]
    D -->|Chưa có lượt hoặc lỗi tạm thời còn lượt| G["Tạo lượt LINEAGE và lưu request.json"]
    F --> H{"Có kết quả Docker đã lưu?"}
    G --> H
    H -->|Có| L{"Container exited với exit code 0?"}
    H -->|Chưa| I["Tạo hoặc tiếp tục theo dõi container Spark"]
    I --> J["Spark đọc Parquet Bronze, gắn locator và ghi rows cùng occurrences"]
    J --> K["Đọc lại Parquet, kiểm tra số dòng, hash và số lần xuất hiện"]
    K -->|Thành công| R["Spark ghi report.json"]
    R -->|Airflow ghi nhận kết quả Docker| L
    I -->|Docker xác nhận thất bại| L
    L -->|Có| M["Đối chiếu report.json, số byte và SHA-256 của các tệp"]
    L -->|Không| Y["Ghi hồ sơ lỗi và xét retry"]
    M --> N["Ghi completion.json và đánh dấu lượt LINEAGE SUCCEEDED"]
    E --> O["Trả SOURCE_LINEAGE_COMPLETE cho normalize_metadata"]
    N --> O
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `source_lineage()` · `run_source_lineage()` | [DAG](../orchestration/dags/bronze_to_silver.py#L66) · [pipeline.py](../orchestration/pipeline.py#L596) | Nhận pointer, đối chiếu build request và xem lượt LINEAGE gần nhất. |
| 02 | `prepare_lineage_attempt()` · `verify_profile_gate()` | [pipeline.py](../orchestration/pipeline.py#L477) · [lineage_report.py](../silver/lineage_report.py#L60) | Xác minh PROFILE thành công thuộc đúng build và đầu vào. Chọn lượt LINEAGE rồi đọc hoặc ghi request. |
| 03 | `run_lineage_container()` | [spark_adapter.py](../orchestration/spark_adapter.py#L25) | Chạy hoặc theo dõi container và ghi kết quả Docker. Nếu đã có kết quả hợp lệ, đọc lại kết quả đó. |
| 04 | `main()` · `lineage_config()` · `attach_locator()` | [source_lineage.py](../orchestration/jobs/source_lineage.py#L14) · [jobs/lineage.py](../silver/jobs/lineage.py#L39) · [lineage.py](../silver/lineage.py#L96) | Đọc file Bronze theo ref, ghi Parquet cho từng nhóm, kiểm tra output và ghi báo cáo. |
| 05 | `record_lineage_success()` · `verify_report()` | [pipeline.py](../orchestration/pipeline.py#L542) · [lineage_report.py](../silver/lineage_report.py#L107) | Xác minh đầu ra, ghi checkpoint và cập nhật lượt `SUCCEEDED`. |

### Example Data

Task giữ các key từ pointer đầu vào, lưu ID và số lượt PROFILE vào `profile_stage_attempt_id` và `profile_attempt_no`, rồi dùng `stage_attempt_id` và `attempt_no` cho lượt LINEAGE hiện tại. Cả nhánh dùng lại lượt `SUCCEEDED` và nhánh vừa chạy Spark thành công đều bàn giao các trường dưới đây.

```json
{
  "profile_stage_attempt_id": "<profile_attempt_uuid>",
  "profile_attempt_no": 1,
  "stage_attempt_id": "<lineage_attempt_uuid>",
  "attempt_no": 1,
  "lineage_status": "SUCCEEDED",
  "lineage_request_ref": "s3://ops/silver-lineage/<silver_build_id>/<execution_id>/<lineage_attempt_uuid>/request.json",
  "lineage_request_sha256": "<sha256>",
  "spark_image": "<spark_image>",
  "lineage_completion_ref": "s3://ops/silver-lineage/<silver_build_id>/<execution_id>/<lineage_attempt_uuid>/completion.json",
  "lineage_completion_sha256": "<sha256>",
  "pipeline_status": "SOURCE_LINEAGE_COMPLETE"
}
```

## 6. Error Handling

```mermaid
flowchart TD
    A["Airflow chạy source_lineage"] --> V["Đọc build request và hồ sơ lượt LINEAGE gần nhất"]
    V -->|Lỗi đọc hoặc đối chiếu| R
    V -->|Hợp lệ| B{"Lượt LINEAGE đã FAILED<br/>với lỗi không retry được hoặc hết lượt?"}
    B -->|Có| G
    B -->|Chưa| C["Xác minh PROFILE, chuẩn bị hoặc phục hồi lượt LINEAGE"]
    C -->|Lỗi kiểm tra hồ sơ, MinIO hoặc PostgreSQL| R
    C -->|Lượt đã SUCCEEDED| S["Xác minh lại checkpoint LINEAGE và trả pointer"]
    S -->|Xác minh lỗi| R
    S -->|Xác minh thành công| U
    C -->|Cần kết quả Spark| D{"Kết quả Docker?"}
    D -->|Chưa xác nhận được, ví dụ quá 2 giờ chờ| R
    D -->|Exited với exit code 0| T["Kiểm tra report và Parquet, ghi checkpoint, cập nhật catalog"]
    T -->|Xác minh hoặc ghi lỗi| R
    T -->|Thành công| U["Task thành công"]
    D -->|Đã xác nhận container thất bại| E["Đọc failure.json nếu có<br/>Ghi attempt-failure.json rồi đánh dấu lượt FAILED"]
    E -->|Hồ sơ lỗi lệch hoặc chưa ghi được trạng thái| R
    E -->|Đã ghi| F{"Lỗi retryable và chưa đủ 3 lượt LINEAGE?"}
    F -->|Có| H["Ném LineageRetryRequired<br/>Lần retry có thể cấp lượt LINEAGE mới cho cùng execution"]
    F -->|Không| G["Đánh dấu execution và build FAILED<br/>Hết lượt do lỗi tạm thời dùng SOURCE_LINEAGE_ATTEMPT_BUDGET_EXHAUSTED"]
    G -->|Lỗi cập nhật catalog| R
    G -->|Đã ghi hoặc đọc lại đúng lỗi đã ghi| I["Ném AirflowFailException để dừng retry"]
    H --> R{"Airflow còn retry?<br/>Tối đa 2 lần sau lần chạy đầu"}
    R -->|Có| J["Chờ 30 giây rồi gọi lại run_source_lineage<br/>Lượt còn RUNNING giữ nguyên UUID và hồ sơ"]
    J --> A
    R -->|Hết| K["Task FAILED<br/>Catalog giữ trạng thái đã ghi thành công"]
```

- **Lỗi Spark được thử lại** · `LINEAGE_IO_TIMEOUT`, `LINEAGE_CONNECTION_ERROR`, `LINEAGE_STORAGE_THROTTLED`, `LINEAGE_STORAGE_UNAVAILABLE`. Airflow retry riêng task LINEAGE và dùng cùng `execution_id`. [Phân loại lỗi](../silver/lineage_report.py#L16) · [Điều phối retry](../orchestration/pipeline.py#L596)
- **Lỗi Spark kết thúc execution** · Ví dụ Spark sai phiên bản, tên cột xung đột, kiểu dữ liệu nguồn chưa hỗ trợ, số dòng lệch, hash dòng khác, bảng occurrences lệch, thiếu Parquet đầu ra hoặc kích thước tệp lệch. Khi xác nhận lỗi cuối, catalog đánh dấu execution và build `FAILED` trong cùng giao dịch. [Kiểm tra cột](../silver/lineage.py#L61) · [Kiểm tra output](../silver/jobs/lineage.py#L39) · [Cập nhật PostgreSQL](../silver/builds.py#L237)
- **Lỗi khi điều phối** · Nếu Docker đã có kết quả nhưng Airflow lỗi lúc kiểm tra báo cáo hoặc ghi checkpoint, retry có thể dùng lại kết quả đã lưu của cùng lượt. Nếu lượt LINEAGE đã được ghi `FAILED` vì lỗi cuối nhưng cập nhật execution và build bị gián đoạn, lần retry tiếp tục cập nhật từ bản ghi đó. [Đọc lại kết quả Docker](../orchestration/spark_adapter.py#L97) · [Khôi phục lỗi cuối](../orchestration/pipeline.py#L596)
