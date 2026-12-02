# Workflow: Chuẩn hóa metadata

## 1. Overview

- **Purpose** · Chuẩn hóa văn bản và ngày trong metadata, thống kê chất lượng của ID và ngày, đồng thời giữ số dòng và dấu vết nguồn.
- **Trigger** · Airflow chạy `normalize_metadata` sau khi task `source_lineage` thành công. NORMALIZE nhận pointer của LINEAGE, trong đó `pipeline_status = SOURCE_LINEAGE_COMPLETE` mô tả kết quả bàn giao. [Thứ tự task trong DAG](../orchestration/dags/bronze_to_silver.py#L99) · [Luồng LINEAGE](05_source_lineage_flow.md)
- **Entry Point** · Task `normalize_metadata(pointer)` gọi `run_normalize_metadata()`. [DAG bronze_to_silver](../orchestration/dags/bronze_to_silver.py#L77)
- **Input** · Pointer từ LINEAGE dùng để đọc build request, đối chiếu lượt LINEAGE trong PostgreSQL và xác minh checkpoint. Từ checkpoint, Airflow lấy `outputs.metadata.rows` làm `metadata_input`. Spark dùng `metadata_input.files[0].ref` để đọc đúng một file Parquet. [Chọn đầu vào](../orchestration/pipeline.py#L623) · [Đọc Parquet](../silver/jobs/normalize_metadata.py#L63)
- **Output**
  - **Parquet trong `silver`** · Các file `part-*.parquet` chứa metadata đã chuẩn hóa tại `s3://silver/builds/<silver_build_id>/executions/<execution_id>/normalize-metadata/<normalize_attempt_id>/rows/`. [Ghi Parquet](../silver/jobs/normalize_metadata.py#L77)
  - **Hồ sơ trong `ops`** · Các file dưới đây nằm tại `s3://ops/silver-normalize-metadata/<silver_build_id>/<execution_id>/<normalize_attempt_id>/`.
    - `request.json` · Yêu cầu chạy của lượt NORMALIZE.
    - `container.json` · Thông tin dùng để nhận diện container.
    - `container-result.json` · Trạng thái khi container kết thúc và mã thoát.
    - `report.json` · Spark ghi sau khi chuẩn hóa thành công, gồm thống kê và danh sách Parquet đầu ra.
    - `completion.json` · Airflow ghi checkpoint sau khi xác minh báo cáo và Parquet đầu ra.
    - `failure.json` · Spark cố ghi khi bắt được lỗi trong lúc chạy job.
    - `attempt-failure.json` · Airflow ghi sau khi xác nhận container thất bại. File này có thể được tạo dù thiếu `failure.json`.
  - **Khi task thành công** · PostgreSQL lưu trạng thái `SUCCEEDED` của lượt. Task trả pointer cho `reconcile_documents`, kèm `normalize_completion_ref` và `normalize_completion_sha256` để đọc checkpoint. [Trả pointer](../orchestration/pipeline.py#L731)

### Pointer trả cho `reconcile_documents`

Hai nhánh vừa chạy Spark thành công và dùng lại lượt `SUCCEEDED` trả cùng cấu trúc pointer. [Tạo và trả pointer](../orchestration/pipeline.py#L715)

| Trường | So với pointer từ `source_lineage` |
| --- | --- |
| `request_root`, `bronze_run_id`, `airflow_dag_run_id`, `silver_build_id`, `execution_id`, `build_request_ref`, `build_request_sha256`, `decision`, `execution_status` | Giữ lại thông tin lần chạy và build. |
| `profile_stage_attempt_id`, `profile_attempt_no`, `profile_status`, `profile_request_ref`, `profile_request_sha256`, `profile_completion_ref`, `profile_completion_sha256` | Giữ lại thông tin PROFILE. |
| `lineage_status`, `lineage_request_ref`, `lineage_request_sha256`, `lineage_completion_ref`, `lineage_completion_sha256` | Giữ lại thông tin LINEAGE. |
| `lineage_stage_attempt_id` | **Thêm mới** để giữ ID lượt LINEAGE đã bàn giao. |
| `stage_attempt_id`, `attempt_no` | **Cập nhật** sang ID và số thứ tự của lượt NORMALIZE. |
| `normalize_request_ref`, `normalize_request_sha256` | **Thêm mới** đường dẫn và hash của request NORMALIZE. |
| `normalize_completion_ref`, `normalize_completion_sha256`, `normalize_status` | **Thêm mới** đường dẫn, hash của checkpoint và trạng thái `SUCCEEDED`. |
| `spark_image` | Được gán lại từ build request. |
| `pipeline_status` | **Cập nhật** thành `NORMALIZE_METADATA_COMPLETE`. |

### Đường dẫn và cột Parquet

Spark ghi vào `s3://silver/builds/<silver_build_id>/executions/<execution_id>/normalize-metadata/<normalize_attempt_id>/rows/` với bucket mặc định. Tên từng file nằm trong `report.json → rows → files` và `completion.json → outputs → metadata → rows → files`. [Ghi Parquet và tạo hồ sơ](../silver/jobs/normalize_metadata.py#L77) · [Tạo checkpoint](../silver/normalize_report.py#L180)

| Cột | Cách xử lý |
| --- | --- |
| `id` | Ghi giá trị nguồn. Spark dùng cột tạm `_id_status` để đếm `PRESENT`, `MISSING`, `EMPTY`, `WHITESPACE_ONLY`. Cột tạm này chỉ dùng để tính thống kê. |
| `title`, `so_ky_hieu`, `loai_van_ban`, `nguon_thu_thap`, `nganh`, `linh_vuc`, `co_quan_ban_hanh`, `chuc_danh`, `nguoi_ky`, `pham_vi`, `thong_tin_ap_dung`, `tinh_trang_hieu_luc` | Chuẩn hóa Unicode NFC, bỏ khoảng trắng ở hai đầu và giữ giá trị `null`. |
| `ngay_ban_hanh`, `ngay_co_hieu_luc`, `ngay_het_hieu_luc`, `ngay_dang_cong_bao` | Mỗi cột là struct gồm `raw_value` kiểu string, `parsed_value` kiểu date, `parse_status` kiểu string. Trạng thái gồm `PARSED`, `MISSING`, `EMPTY`, `INVALID_DATE`, `UNSUPPORTED_FORMAT`. |
| `source_locator` | Giữ struct từ LINEAGE gồm `object_ref`, `object_sha256`, `source_path`, `config`, `split`, `snapshot_id`, `bronze_run_id`, `source_id`, `source_keys` (gồm `id` đối với metadata), `row_hash`, `row_hash_version`. |
| `normalizer_version` | Thêm giá trị `metadata-normalizer-v1` cho mỗi dòng. |

Ví dụ `05/04/2024` được hiểu là ngày 5 tháng 4 theo thứ tự ngày/tháng/năm. Với `31/02/2024`, Spark giữ chuỗi ở `raw_value`, đặt `parsed_value = null` và `parse_status = INVALID_DATE`. Dòng vẫn được ghi vào Parquet. [Quy tắc chuẩn hóa](../silver/normalize.py#L37) · [Tạo các cột đầu ra](../silver/jobs/normalize_metadata.py#L19)

### Đường dẫn và các key của hồ sơ JSON

Với bucket mặc định `ops`, bảy file dưới đây nằm trong `s3://ops/silver-normalize-metadata/<silver_build_id>/<execution_id>/<normalize_attempt_id>/`. File lỗi được ghi theo từng nhánh xử lý.

#### `request.json`

Airflow ghi yêu cầu riêng cho lượt NORMALIZE sau khi đối chiếu checkpoint LINEAGE. [Lấy dữ liệu LINEAGE](../orchestration/pipeline.py#L623) · [Tạo request NORMALIZE](../orchestration/pipeline.py#L697)

- **Key cấp ngoài** · `record_version`, `stage`, `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `silver_bucket`, `code`, `lineage_stage_attempt_id`, `lineage_request_ref`, `lineage_request_sha256`, `lineage_completion_ref`, `lineage_completion_sha256`, `build_request_ref`, `build_request_sha256`, `metadata_input`, `config`, `stage_attempt_id`, `attempt_no`, `output_key`, `data_output_prefix`.
- **`metadata_input`** · `prefix`, `row_count`, `schema`, `schema_sha256`, `files`. Mỗi phần tử trong `files` có `ref`, `size_bytes`, `sha256`. `schema` có `type` và `fields`, mỗi phần tử trong `fields` có `name`, `type`, `nullable`, `metadata`. [Kiểm tra hồ sơ đầu vào](../silver/normalize_report.py#L50)
- **`code`** · Các mục `profile`, `profile_errors`, `report_io`, `entrypoint`, `lineage`, `lineage_job`, `lineage_io`, `lineage_entrypoint`, `normalize`, `normalize_job`, `normalize_io`, `normalize_entrypoint`, `reconcile_checks`, `reconcile_job`, `reconcile_io`, `reconcile_entrypoint`, `spark_adapter`, `spark_defaults`, `identity`, `catalog`, `stage_catalog`, `lookup`, `orchestration` được chép từ build request. Mỗi mục có `path`, `sha256`. Job đối chiếu bytes của bốn file `normalize`, `normalize_job`, `normalize_io`, `normalize_entrypoint` bên trong container. [Tạo danh sách code](../orchestration/pipeline.py#L193) · [Kiểm tra code trong container](../orchestration/jobs/normalize_metadata.py#L35)
- **`config`** · `stage`, `version`, `date_columns`, `date_formats`, `ambiguous_numeric_date_order`, `date_display_format`, `text`. Trong `text` có `unicode`, `trim_outer_whitespace`. [Cấu hình NORMALIZE](../silver/normalize.py#L27)

#### `container.json`

Airflow ghi thông tin container để nhận diện và theo dõi cùng container khi retry. [Định danh Docker](../silver/profile_report.py#L81) · [Ghi hồ sơ Docker](../orchestration/spark_adapter.py#L126)

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`.

#### `container-result.json`

Airflow ghi khi Docker báo container `exited` hoặc `dead`. [Ghi kết quả Docker](../orchestration/spark_adapter.py#L131)

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`, `container_state`, `exit_code`.

#### `report.json`

Spark ghi sau khi chuẩn hóa, đọc lại Parquet và kiểm tra số dòng cùng các cặp `id`, `source_locator`. [Ghi report](../orchestration/jobs/normalize_metadata.py#L56) · [Thống kê và kiểm tra dữ liệu](../silver/jobs/normalize_metadata.py#L46)

- **Key cấp ngoài** · `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `lineage_stage_attempt_id`, `lineage_request_ref`, `lineage_request_sha256`, `lineage_completion_ref`, `lineage_completion_sha256`, `stage_attempt_id`, `attempt_no`, `stage`, `request_sha256`, `status`, `config`, `source_rows`, `id_status_counts`, `date_status_counts`, `rows`.
- **`config`** · Cùng cấu trúc với `request.json`.
- **`id_status_counts`** · `PRESENT`, `MISSING`, `EMPTY`, `WHITESPACE_ONLY`.
- **`date_status_counts`** · `ngay_ban_hanh`, `ngay_co_hieu_luc`, `ngay_het_hieu_luc`, `ngay_dang_cong_bao`. Mỗi mục có `PARSED`, `MISSING`, `EMPTY`, `INVALID_DATE`, `UNSUPPORTED_FORMAT`.
- **`rows`** · `prefix`, `row_count`, `schema`, `schema_sha256`, `files`. Mỗi phần tử trong `files` có `ref`, `size_bytes`, `sha256`. `schema` có cùng dạng như `metadata_input.schema`, với cấu trúc cột Parquet đã chuẩn hóa. [Tạo hồ sơ file Parquet](../silver/jobs/lineage.py#L15)

#### `completion.json`

Airflow ghi sau khi xác nhận container thành công, đối chiếu báo cáo với request, kiểm tra tổng các bộ đếm và đọc lại bytes Parquet đầu ra để so kích thước và SHA-256. PostgreSQL lưu ref và hash của checkpoint khi đánh dấu lượt `SUCCEEDED`. [Xác minh và ghi checkpoint](../silver/normalize_report.py#L160) · [Cập nhật PostgreSQL](../orchestration/pipeline.py#L731)

- **Key cấp ngoài** · `record_version`, `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `lineage_stage_attempt_id`, `lineage_request_ref`, `lineage_request_sha256`, `lineage_completion_ref`, `lineage_completion_sha256`, `stage_attempt_id`, `attempt_no`, `stage`, `request_sha256`, `status`, `config`, `request_ref`, `build_request_ref`, `build_request_sha256`, `container_id`, `exit_code`, `container_result_ref`, `container_result_sha256`, `report_ref`, `report_sha256`, `outputs`.
- **`outputs.metadata.rows`** · `prefix`, `row_count`, `schema`, `schema_sha256`, `files`. Giá trị được lấy từ `rows` trong report. `reconcile_documents` lấy mục này làm đầu vào metadata. [Đọc đầu vào RECONCILE](../silver/reconcile_report.py#L86)

#### `failure.json`

Spark cố ghi khi bắt được ngoại lệ trong phần kiểm tra checkpoint và code, khởi tạo Spark, chuẩn hóa hoặc ghi báo cáo. [Ghi lỗi Spark](../orchestration/jobs/normalize_metadata.py#L61)

- `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `lineage_stage_attempt_id`, `lineage_request_ref`, `lineage_request_sha256`, `lineage_completion_ref`, `lineage_completion_sha256`, `stage_attempt_id`, `attempt_no`, `stage`, `request_sha256`, `status`, `error_code`, `retryable`, `exception_type`.

#### `attempt-failure.json`

Airflow xác minh kết quả Docker thất bại, đối chiếu `failure.json` nếu có rồi ghi file này. Sau đó Airflow lưu ref của nó vào `error_ref` khi đánh dấu lượt NORMALIZE `FAILED`. [Ghi hồ sơ lỗi lượt](../orchestration/pipeline.py#L644)

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`, `container_state`, `exit_code`, `container_result_ref`, `container_result_sha256`, `job_failure_ref`, `job_failure_sha256`, `error_code`, `retryable`.
- `job_failure_ref` và `job_failure_sha256` là `null` khi thiếu `failure.json`. Airflow lấy mã lỗi từ file hợp lệ nếu có. Khi thiếu file, container `exited` với mã `75` được phân loại là `NORMALIZE_METADATA_TEMPORARY_IO_ERROR`, các trường hợp thất bại còn lại dùng `NORMALIZE_METADATA_UNKNOWN_ERROR`. [Mã lỗi và phân loại](../silver/normalize_report.py#L17)

## 2. Execution Flow

```mermaid
flowchart TD
    A["normalize_metadata nhận pointer từ LINEAGE"] --> B["Đối chiếu build request và xem lượt NORMALIZE gần nhất"]
    B -->|Lỗi cuối đã xác nhận| X["Hoàn tất ghi execution và build FAILED"]
    B -->|Tiếp tục| C["Xác minh checkpoint LINEAGE và lấy outputs.metadata.rows"]
    C --> D["Chọn lượt NORMALIZE rồi đối chiếu request.json"]
    D -->|Lượt đã SUCCEEDED| E["Kiểm tra đường dẫn, hash và định danh checkpoint đã lưu"]
    D -->|Lượt RUNNING hoặc vừa được cấp| F["Gắn request vào catalog, chạy hoặc theo dõi container"]
    F -->|Có kết quả Docker đã lưu| J{"Container exited với mã 0?"}
    F -->|Cần chạy job| G["Xác minh LINEAGE, hash code và phiên bản Spark"]
    G --> H["Kiểm tra bytes và schema file metadata, rồi chuẩn hóa"]
    H --> I["Ghi và đọc lại Parquet, kiểm tra số dòng và locator, ghi report"]
    I --> J
    F -->|Docker xác nhận lỗi| J
    J -->|Không| Y["Ghi lỗi lượt và xét retry"]
    J -->|Có| K["Kiểm tra report và bytes đầu ra, ghi completion.json"]
    K --> L["Đánh dấu lượt NORMALIZE SUCCEEDED"]
    E --> M["Trả NORMALIZE_METADATA_COMPLETE cho reconcile_documents"]
    L --> M
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `normalize_metadata()` · `run_normalize_metadata()` | [DAG](../orchestration/dags/bronze_to_silver.py#L77) · [pipeline.py](../orchestration/pipeline.py#L684) | Đọc build request và xử lý lỗi cuối của lượt trước nếu có. |
| 02 | `_normalize_input()` · `load_metadata_input()` | [pipeline.py](../orchestration/pipeline.py#L623) · [normalize_report.py](../silver/normalize_report.py#L81) | Đối chiếu catalog LINEAGE, xác minh checkpoint và lấy bộ metadata cụ thể. |
| 03 | `get_or_start_attempt()` · `load_request()` | [stage_attempts.py](../silver/stage_attempts.py#L44) · [normalize_report.py](../silver/normalize_report.py#L106) | Dùng lại hoặc cấp lượt, đọc và xác minh request của lượt. |
| 04 | `run_normalize_container()` · `main()` | [spark_adapter.py](../orchestration/spark_adapter.py#L35) · [jobs/normalize_metadata.py](../orchestration/jobs/normalize_metadata.py#L16) | Chạy hoặc theo dõi Docker. Spark kiểm tra lại đầu vào cùng code và ghi báo cáo. |
| 05 | `normalize_metadata()` · `normalize_rows()` · `quality_counts()` | [silver/jobs/normalize_metadata.py](../silver/jobs/normalize_metadata.py#L19) | Chuẩn hóa các cột, tính thống kê, ghi Parquet và kiểm tra dữ liệu đã ghi. |
| 06 | `publish_completion()` hoặc `load_completion()` | [normalize_report.py](../silver/normalize_report.py#L160) | Ghi checkpoint sau khi xác minh đầu ra, hoặc xác minh checkpoint đã lưu khi dùng lại lượt thành công. |


### Example Data

Ví dụ các trường được bổ sung hoặc gán lại trên pointer khi thành công.

```json
{
  "lineage_stage_attempt_id": "<lineage_attempt_uuid>",
  "stage_attempt_id": "<normalize_attempt_uuid>",
  "attempt_no": 1,
  "spark_image": "<spark_image>",
  "normalize_request_ref": "s3://ops/silver-normalize-metadata/<silver_build_id>/<execution_id>/<normalize_attempt_uuid>/request.json",
  "normalize_request_sha256": "<sha256>",
  "normalize_completion_ref": "s3://ops/silver-normalize-metadata/<silver_build_id>/<execution_id>/<normalize_attempt_uuid>/completion.json",
  "normalize_completion_sha256": "<sha256>",
  "normalize_status": "SUCCEEDED",
  "pipeline_status": "NORMALIZE_METADATA_COMPLETE"
}
```

## 6. Error Handling

```mermaid
flowchart TD
    A["Airflow chạy normalize_metadata"] --> B{"Lượt trước đã FAILED với lỗi cuối?"}
    B -->|Có| T
    B -->|Chưa| C["Kiểm tra LINEAGE và chuẩn bị hoặc dùng lại lượt NORMALIZE"]
    C -->|Lỗi đọc, đối chiếu hoặc xác minh checkpoint| R
    C -->|Cần kết quả Spark| D{"Kết quả container?"}
    D -->|Chưa xác nhận được| R
    D -->|Exited với mã 0| E["Kiểm tra report và Parquet, ghi checkpoint"]
    E -->|Lỗi kiểm tra hoặc ghi| R
    E -->|Thành công| S["Lượt NORMALIZE SUCCEEDED"]
    D -->|Container đã kết thúc thất bại| F{"Có failure.json hợp lệ?"}
    F -->|Có| G["Phân loại theo error_code trong failure.json"]
    F -->|Thiếu file và exited với mã 75| H["Phân loại lỗi I/O tạm thời"]
    F -->|Thiếu file với kết quả Docker khác| I["Phân loại lỗi UNKNOWN"]
    F -->|Hồ sơ sai hoặc lỗi đọc| R
    G --> J["Ghi attempt-failure.json rồi đánh dấu lượt FAILED"]
    H --> J
    I --> J
    J -->|Chưa ghi được| R
    J -->|Đã ghi| K{"Lỗi cho retry và còn lượt NORMALIZE?"}
    K -->|Có| R
    K -->|Không| T["Đánh dấu execution và build FAILED"]
    T -->|Đã ghi| U["AirflowFailException dừng retry"]
    T -->|Lỗi cập nhật| R
    R{"Airflow còn retry?"} -->|Có| V["Sau 30 giây, chạy lại task trong cùng execution"]
    V --> A
    R -->|Hết| W["Task Airflow FAILED"]
```

- **Retry của Airflow và lượt NORMALIZE** · Airflow cho tối đa 2 lần retry sau lần chạy đầu. Mỗi execution có tối đa 3 lượt NORMALIZE. Nếu lượt vẫn `RUNNING`, lần retry dùng cùng UUID, request và kết quả Docker đã lưu nếu có. Nếu catalog đã ghi lượt `FAILED` có thể retry và còn lượt, lần chạy lại cấp UUID NORMALIZE mới cho cùng `execution_id`. [Cấu hình Airflow](../orchestration/dags/bronze_to_silver.py#L77) · [Chọn lượt](../silver/stage_attempts.py#L44)
- **Lỗi Spark có thể retry** · `NORMALIZE_METADATA_IO_TIMEOUT`, `NORMALIZE_METADATA_CONNECTION_ERROR`, `NORMALIZE_METADATA_STORAGE_THROTTLED`, `NORMALIZE_METADATA_STORAGE_UNAVAILABLE`, `NORMALIZE_METADATA_TEMPORARY_IO_ERROR`. Job dùng exit code `75` cho lỗi tạm thời khi đọc request, hoặc khi lỗi gốc và lỗi ghi `failure.json` đều thuộc loại retryable. [Phân loại lỗi](../silver/normalize_report.py#L17) · [Trả exit code 75](../orchestration/jobs/normalize_metadata.py#L23) · [Xử lý lỗi ghi failure](../orchestration/jobs/normalize_metadata.py#L61)
- **Lỗi Spark kết thúc execution** · Ví dụ số file khác 1, schema hoặc số dòng lệch, cặp ID và locator lệch, hash file đầu vào sai, code hoặc phiên bản Spark lệch. Nếu lỗi được retry nhưng lượt thứ ba đã thất bại, catalog ghi `NORMALIZE_METADATA_ATTEMPT_BUDGET_EXHAUSTED`. [Kiểm tra đầu vào và đầu ra](../silver/jobs/normalize_metadata.py#L63) · [Đánh dấu lỗi cuối](../orchestration/pipeline.py#L673)
- **Lỗi khi điều phối** · Lỗi đối chiếu LINEAGE, chờ Docker hoặc ghi checkpoint đi theo retry của Airflow. Nếu lần trước đã ghi lượt NORMALIZE `FAILED` vì lỗi cuối rồi bị gián đoạn trước khi cập nhật build, lần chạy lại tiếp tục xử lý từ bản ghi lỗi đó. [Điều phối retry](../orchestration/pipeline.py#L684) · [Chờ Docker](../orchestration/spark_adapter.py#L131)
