# Workflow: Đối soát tài liệu Silver

## 1. Overview

- **Purpose** · Ghép metadata đã chuẩn hóa với content theo `id`, chọn dòng đại diện, ghi nhận cách xử lý từng lần xuất hiện của dòng nguồn và tập hợp các trường hợp cần cách ly.
- **Trigger** · Airflow chạy `reconcile_documents` sau khi task `normalize_metadata` thành công. [Thứ tự task trong DAG](../orchestration/dags/bronze_to_silver.py#L99) · [Luồng NORMALIZE](06_normalize_metadata_flow.md)
- **Entry Point** · Task `reconcile_documents(pointer)` gọi `run_reconcile_documents()`. [DAG bronze_to_silver](../orchestration/dags/bronze_to_silver.py#L88)
- **Input** · Pointer từ NORMALIZE chứa định danh build, ID của các lượt NORMALIZE và LINEAGE, ref và SHA-256 của request cùng checkpoint. Airflow đối chiếu catalog rồi lấy bốn bộ Parquet từ hai checkpoint. [Đối chiếu catalog](../orchestration/pipeline.py#L739) · [Lấy dữ liệu đầu vào](../silver/reconcile_report.py#L86)
- **Output**
  - **Parquet trong `silver`** · Các file `part-*.parquet` trong ba thư mục `documents/`, `source_dispositions/`, `quarantine/`, dưới `s3://silver/builds/<silver_build_id>/executions/<execution_id>/reconcile-documents/<reconcile_attempt_id>/`. [Ghi Parquet](../silver/jobs/reconcile_documents.py#L120)
  - **JSON trong `ops`** · `request.json` lưu yêu cầu chạy. `container.json` và `container-result.json` lưu định danh và kết quả Docker. `report.json` lưu thống kê và danh sách Parquet. `completion.json` lưu checkpoint sau khi xác minh. Nhánh lỗi có thể ghi `failure.json` từ Spark và `attempt-failure.json` từ Airflow. Đường dẫn mặc định là `s3://ops/silver-reconcile-documents/<silver_build_id>/<execution_id>/<reconcile_attempt_id>/`. [Hồ sơ Spark](../orchestration/jobs/reconcile_documents.py#L54) · [Ghi checkpoint](../silver/reconcile_report.py#L154)
  - **Khi task thành công** · Catalog ghi lượt RECONCILE là `SUCCEEDED`. Task trả pointer cuối của DAG với `pipeline_status = RECONCILE_DOCUMENTS_COMPLETE`. Nhánh này chỉ cập nhật lượt RECONCILE. Build và execution tiếp tục mang trạng thái `RUNNING` trong luồng hiện tại. [Ghi trạng thái và trả pointer](../orchestration/pipeline.py#L823)

### Trạng thái code hiện tại

Các phần dưới mô tả luồng mà các nhánh trong code triển khai. Có hai tham chiếu chặn lần chạy từ đầu và một điểm lệch ở nhánh phục hồi lỗi.

| Vị trí | Hiện trạng |
| --- | --- |
| [run_reconcile_documents()](../orchestration/pipeline.py#L776) | Dòng tạo `root` đọc biến cục bộ `request` trước khi gán. Python ném `UnboundLocalError` tại đó, trước khi task tra cứu hoặc cấp lượt RECONCILE. |
| [load_request()](../silver/reconcile_report.py#L117) | Hàm gọi `output_key(request)` để dựng prefix. Module hiện thiếu định nghĩa hoặc import cho hàm này, nên khi chạy tới đó sẽ ném `NameError`. |
| [Tra cứu và cấp lượt RECONCILE](../orchestration/pipeline.py#L777) | Tra cứu lỗi cuối dùng stage `RECONCILE_DOCUMENTS` còn lúc cấp lượt dùng `reconcile_report.STAGE` có giá trị `reconcile-documents`. Catalog lọc theo tên stage chính xác, nên nhánh phục hồi lỗi cuối có thể bỏ qua lượt đã ghi. [Giá trị STAGE](../silver/reconcile_report.py#L28) · [Truy vấn catalog](../silver/stage_attempts.py#L32) |

### Pointer cuối của task

Pointer bắt đầu từ `**pointer` của NORMALIZE. Các trường thêm hoặc gán lại được liệt kê dưới đây. [Tạo pointer và trả kết quả](../orchestration/pipeline.py#L807)

| Trường | Giá trị sau RECONCILE |
| --- | --- |
| `normalize_stage_attempt_id` | Thêm mới để lưu ID lượt NORMALIZE trước khi ghi đè `stage_attempt_id`. |
| `stage_attempt_id`, `attempt_no` | Cập nhật sang ID và số thứ tự lượt RECONCILE. |
| `reconcile_request_ref`, `reconcile_request_sha256` | Đường dẫn và SHA-256 của `request.json`. |
| `reconcile_completion_ref`, `reconcile_completion_sha256` | Đường dẫn và SHA-256 của `completion.json` đã ghi trong catalog. |
| `reconcile_status`, `pipeline_status` | `SUCCEEDED` và `RECONCILE_DOCUMENTS_COMPLETE`. |
| `spark_image` | Gán lại từ build request. |

Các trường còn lại đi theo pointer từ NORMALIZE, gồm thông tin DAG run, Bronze run, build, execution và các ref/hash của PROFILE, LINEAGE và NORMALIZE. [Cấu trúc pointer NORMALIZE](06_normalize_metadata_flow.md#pointer-trả-cho-reconcile_documents)

### Parquet đầu ra

| Thư mục | Các cột |
| --- | --- |
| `documents/` | `id`, `title`, `so_ky_hieu`, `ngay_ban_hanh`, `loai_van_ban`, `ngay_co_hieu_luc`, `ngay_het_hieu_luc`, `nguon_thu_thap`, `ngay_dang_cong_bao`, `nganh`, `linh_vuc`, `co_quan_ban_hanh`, `chuc_danh`, `nguoi_ky`, `pham_vi`, `thong_tin_ap_dung`, `tinh_trang_hieu_luc`, `normalizer_version`, `metadata_locator`, `content_html`, `content_locator`, `content_status`. Bốn cột ngày giữ struct `raw_value`, `parsed_value`, `parse_status` từ NORMALIZE. |
| `source_dispositions/` | `config`, `id`, `source_locator`, `reason`, `occurrence_count`. Mỗi dòng ghi cách xử lý và số lần xuất hiện với lý do đó. |
| `quarantine/` | Cùng năm cột với `source_dispositions/`, gồm các lý do cách ly trong bảng bên dưới. |

`metadata_locator`, `content_locator` và `source_locator` dùng struct từ LINEAGE có `object_ref`, `object_sha256`, `source_path`, `config`, `split`, `snapshot_id`, `bronze_run_id`, `source_id`, `source_keys` (gồm `id` cho metadata và content), `row_hash`, `row_hash_version`. `content_html` và `content_locator` là `null` nếu tài liệu thiếu content hoặc content có xung đột. [Gắn locator](../silver/lineage.py#L96) · [Chọn dòng và ghép tài liệu](../silver/jobs/reconcile_documents.py#L84)

### Quy tắc đối soát

`reconcile_rows()` xét các ID có trạng thái `PRESENT`. Với mỗi ID, hàm đếm số `row_hash` khác nhau để phát hiện biến thể và dùng locator nhỏ nhất làm đại diện khi ID đủ điều kiện. Tài liệu được tạo từ metadata đủ điều kiện rồi ghép trái với content. `content_status` có ba giá trị là `matched`, `missing_content_in_snapshot` và `content_conflict`. [Đếm biến thể và chọn đại diện](../silver/jobs/reconcile_documents.py#L22) · [Ghép tài liệu](../silver/jobs/reconcile_documents.py#L54)

| `reason` | Khi ghi vào `source_dispositions` | Vào `quarantine` |
| --- | --- | --- |
| `USED` | Một lần xuất hiện của locator được chọn làm đại diện. |  |
| `EXACT_DUPLICATE` | Các lần xuất hiện dư của một ID đủ điều kiện, có cùng biến thể đã chọn. |  |
| `ID_MISSING`, `ID_EMPTY`, `ID_WHITESPACE_ONLY` | ID là null, chuỗi rỗng hoặc chỉ có khoảng trắng. | Có |
| `METADATA_CONFLICT` | Một ID metadata có nhiều hash nguồn. ID đó bị loại khỏi `documents`. | Có |
| `ORPHAN_CONTENT` | ID content có mặt nhưng thiếu metadata hợp lệ theo ID. | Có |
| `BLOCKED_BY_METADATA_CONFLICT` | Content bị cách ly theo xung đột của metadata cùng ID. | Có |
| `CONTENT_CONFLICT` | Content có nhiều hash nguồn trong khi metadata cùng ID đủ điều kiện. Tài liệu giữ metadata và mang trạng thái `content_conflict`. | Có |

Code giữ nguyên ID gốc khi ghép. Với content có ID hợp lệ, thứ tự chọn lý do chặn là thiếu metadata, metadata xung đột, rồi content xung đột. Spark kiểm tra số lần xuất hiện theo từng locator bằng bảng LINEAGE, đồng thời đối chiếu lại tập tài liệu và tập cách ly sau khi ghi Parquet. [Phân loại và ghép](../silver/jobs/reconcile_documents.py#L30) · [Đọc lại và kiểm tra đầu ra](../silver/jobs/reconcile_documents.py#L127)

### Các key của hồ sơ JSON

Các tên file dưới đây nối vào đường dẫn `ops` trong mục Output. Ký hiệu `[]` chỉ một phần tử trong danh sách.

#### `request.json`

- **Key cấp ngoài** · `record_version`, `stage`, `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `silver_bucket`, `code`, `build_request_ref`, `build_request_sha256`, `upstream`, `config`, `inputs`, `stage_attempt_id`, `attempt_no`, `output_key`, `data_output_prefix`.
- **`upstream`** · `normalize`, `lineage`. Mỗi mục có `stage_attempt_id`, `request_ref`, `request_sha256`, `checkpoint_ref`, `checkpoint_sha256`.
- **`inputs`** · `metadata`, `content`, `metadata_occurrences`, `content_occurrences`. Mỗi mục có `prefix`, `row_count`, `schema`, `schema_sha256`, `files`. Mỗi mục trong `files[]` có `ref`, `size_bytes`, `sha256`. `schema` có `type` và `fields`, mỗi mục trong `fields[]` có `name`, `type`, `nullable`, `metadata`.
- **`code`** · `profile`, `profile_errors`, `report_io`, `entrypoint`, `lineage`, `lineage_job`, `lineage_io`, `lineage_entrypoint`, `normalize`, `normalize_job`, `normalize_io`, `normalize_entrypoint`, `reconcile_checks`, `reconcile_job`, `reconcile_io`, `reconcile_entrypoint`, `spark_adapter`, `spark_defaults`, `identity`, `catalog`, `stage_catalog`, `lookup`, `orchestration`. Mỗi mục có `path`, `sha256`. Spark đối chiếu hash của bốn file RECONCILE trong container. [Tạo danh sách code](../orchestration/pipeline.py#L193) · [Các file RECONCILE](../silver/reconcile_report.py#L22) · [Kiểm tra code](../orchestration/jobs/reconcile_documents.py#L34)
- **`config`** · `stage`, `version`, `join_key`, `payload_identity`, `representative`, `occurrence_check`. [Tạo request](../orchestration/pipeline.py#L783) · [Cấu hình RECONCILE](../silver/reconcile_report.py#L35)

#### `container.json`

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`. [Định danh Docker](../silver/profile_report.py#L81) · [Ghi hồ sơ container](../orchestration/spark_adapter.py#L126)

#### `container-result.json`

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`, `container_state`, `exit_code`. [Ghi kết quả Docker](../orchestration/spark_adapter.py#L131)

#### `report.json`

- **Key cấp ngoài** · `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `build_request_ref`, `build_request_sha256`, `stage_attempt_id`, `attempt_no`, `upstream`, `stage`, `request_sha256`, `status`, `config`, `outputs`, `source_counts`, `source_id_counts`, `document_status_counts`.
- **`upstream` và `config`** · Cùng key như trong `request.json`.
- **`outputs`** · `documents`, `source_dispositions`, `quarantine`. Mỗi mục có `prefix`, `row_count`, `schema`, `schema_sha256`, `files` với cấu trúc như hồ sơ trong `request.json`.
- **`source_counts`** · `metadata` và `content`, mỗi mục có các key `reason` thực tế phát sinh và tổng `occurrence_count` của từng lý do.
- **`source_id_counts`** · `metadata` và `content`, mỗi mục có các key `reason` thực tế phát sinh, trừ các lý do bắt đầu bằng `ID_`. Giá trị là số ID khác nhau của từng lý do.
- **`document_status_counts`** · Các trạng thái thực tế phát sinh trong `matched`, `missing_content_in_snapshot`, `content_conflict`. Giá trị là số tài liệu của từng trạng thái. [Tính số liệu](../silver/jobs/reconcile_documents.py#L133) · [Ghi report](../orchestration/jobs/reconcile_documents.py#L54)

#### `completion.json`

- **Key cấp ngoài** · `record_version`, `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `build_request_ref`, `build_request_sha256`, `stage_attempt_id`, `attempt_no`, `upstream`, `stage`, `request_sha256`, `config`, `status`, `request_ref`, `container_id`, `exit_code`, `container_result_ref`, `container_result_sha256`, `report_ref`, `report_sha256`, `outputs`.
- **`upstream`, `config`, `outputs`** · Cùng key như trong `report.json`. Airflow xác minh container, đối chiếu report với request, so byte và SHA-256 của ba bộ Parquet và kiểm tra các tổng đếm trước khi ghi. [Xác minh và ghi checkpoint](../silver/reconcile_report.py#L154)

#### `failure.json`

- `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `build_request_ref`, `build_request_sha256`, `stage_attempt_id`, `attempt_no`, `upstream`, `stage`, `request_sha256`, `status`, `error_code`, `retryable`, `exception_type`. Spark cố ghi khi bắt được ngoại lệ trong phần kiểm tra đầu vào, khởi tạo Spark, đối soát hoặc ghi báo cáo. [Ghi lỗi Spark](../orchestration/jobs/reconcile_documents.py#L58)

#### `attempt-failure.json`

- `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`, `container_state`, `exit_code`, `container_result_ref`, `container_result_sha256`, `job_failure_ref`, `job_failure_sha256`, `error_code`, `retryable`.
- Airflow ghi sau khi xác minh container thất bại. Hai trường `job_failure_ref` và `job_failure_sha256` là `null` khi thiếu `failure.json`. Catalog lưu ref của `attempt-failure.json` vào `error_ref`. [Ghi lỗi của lượt](../orchestration/pipeline.py#L644)

## 2. Execution Flow

```mermaid
flowchart TD
    A["reconcile_documents nhận pointer từ NORMALIZE"] --> B["Đọc build request và xét lượt RECONCILE trước"]
    B -.->|Code hiện tại| X["UnboundLocalError khi dựng root"]
    B --> C["Đối chiếu hai lượt NORMALIZE và LINEAGE trong catalog"]
    C --> D["Đọc hai checkpoint, chọn bốn bộ Parquet và chuẩn bị request"]
    D -.->|Code hiện tại nếu tới đây| Y["NameError khi load_request gọi output_key"]
    D --> E{"Lượt RECONCILE đã SUCCEEDED?"}
    E -->|Có| F["Xác minh checkpoint đã lưu"]
    E -->|Chưa| G["Gắn request vào catalog, chạy hoặc theo dõi container"]
    G -->|Cần chạy job| H["Spark kiểm tra checkpoint, code, phiên bản và bốn bộ đầu vào"]
    H --> I["Đối soát theo ID, ghi và kiểm tra ba bộ Parquet, ghi report"]
    I --> J{"Container exited với mã 0?"}
    G -->|Có kết quả Docker| J
    J -->|Không| K["Ghi lỗi và xét retry"]
    J -->|Có| L["Xác minh report và Parquet, ghi completion.json"]
    L --> M["Đánh dấu lượt RECONCILE SUCCEEDED"]
    F --> N["Trả RECONCILE_DOCUMENTS_COMPLETE"]
    M --> N
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `reconcile_documents()` · `run_reconcile_documents()` | [DAG](../orchestration/dags/bronze_to_silver.py#L88) · [Điều phối](../orchestration/pipeline.py#L770) | Đọc build request, chọn hoặc khôi phục lượt trong cùng execution. |
| 02 | `_reconcile_upstream()` · `load_inputs()` | [pipeline.py](../orchestration/pipeline.py#L739) · [reconcile_report.py](../silver/reconcile_report.py#L86) | Đối chiếu catalog và checkpoint để tìm bốn bộ dữ liệu Silver. |
| 03 | `load_request()` · `run_reconcile_container()` | [Kiểm tra request](../silver/reconcile_report.py#L100) · [Docker adapter](../orchestration/spark_adapter.py#L46) | Xác minh định danh và prefix, sau đó chạy container hoặc dùng kết quả đã lưu. |
| 04 | `main()` · `reconcile_documents()` · `reconcile_rows()` | [Spark entry point](../orchestration/jobs/reconcile_documents.py#L16) · [Spark job](../silver/jobs/reconcile_documents.py#L114) · [Đối soát theo ID](../silver/jobs/reconcile_documents.py#L54) | Kiểm tra đầu vào, chọn dòng đại diện, phân loại từng lần xuất hiện rồi ghi và kiểm tra Parquet. |
| 05 | `publish_completion()` hoặc `load_completion()` | [reconcile_report.py](../silver/reconcile_report.py#L154) | Ghi checkpoint mới hoặc xác minh checkpoint của lượt đã thành công. |

## 4. Data Flow

| Key trong `inputs` | Lấy từ checkpoint | Đường dẫn bên dưới `s3://silver/builds/<silver_build_id>/executions/<execution_id>/` |
| --- | --- | --- |
| `metadata` | NORMALIZE · `outputs.metadata.rows` | `normalize-metadata/<normalize_attempt_id>/rows/` |
| `content` | LINEAGE · `outputs.content.rows` | `lineage/<lineage_attempt_id>/rows/content/` |
| `metadata_occurrences` | LINEAGE · `outputs.metadata.occurrences` | `lineage/<lineage_attempt_id>/occurrences/metadata/` |
| `content_occurrences` | LINEAGE · `outputs.content.occurrences` | `lineage/<lineage_attempt_id>/occurrences/content/` |

Spark đọc các ref được liệt kê trong `inputs.*.files`, kiểm tra số byte, SHA-256 và schema. Đầu ra đi từ Parquet sang `report.json → outputs`, rồi từ report sang `completion.json → outputs`. [Đọc đầu vào](../silver/jobs/reconcile_documents.py#L105) · [Ghi hồ sơ đầu ra](../silver/jobs/reconcile_documents.py#L145)

### Example Data

Với một ID A có hai dòng metadata giống nhau và một dòng content tương ứng, Spark tạo một tài liệu `matched`. Hai lần xuất hiện metadata được ghi thành `USED = 1` và `EXACT_DUPLICATE = 1` trong `source_dispositions`. Dòng content có `USED = 1`. [Phân bổ số lần xuất hiện](../silver/jobs/reconcile_documents.py#L30)

Ví dụ các trường được thêm hoặc gán lại khi trả pointer thành công.

```json
{
  "normalize_stage_attempt_id": "<normalize_attempt_uuid>",
  "stage_attempt_id": "<reconcile_attempt_uuid>",
  "attempt_no": 1,
  "spark_image": "<spark_image>",
  "reconcile_request_ref": "s3://ops/silver-reconcile-documents/<silver_build_id>/<execution_id>/<reconcile_attempt_uuid>/request.json",
  "reconcile_request_sha256": "<sha256>",
  "reconcile_completion_ref": "s3://ops/silver-reconcile-documents/<silver_build_id>/<execution_id>/<reconcile_attempt_uuid>/completion.json",
  "reconcile_completion_sha256": "<sha256>",
  "reconcile_status": "SUCCEEDED",
  "pipeline_status": "RECONCILE_DOCUMENTS_COMPLETE"
}
```

## 6. Error Handling

```mermaid
flowchart TD
    A["Airflow chạy reconcile_documents"] --> B["Kiểm tra hồ sơ build, catalog và checkpoint đầu vào"]
    B -->|Lỗi điều phối hoặc lỗi code| R
    B --> C{"Kết quả của lượt"}
    C -->|Lỗi cuối đã ghi và tra cứu được| T
    C -->|Lượt cũ SUCCEEDED| U["Xác minh checkpoint đã lưu"]
    C -->|Docker exited với mã 0| J["Xác minh report, Parquet và ghi checkpoint"]
    U -->|Lỗi xác minh| R
    J -->|Lỗi xác minh hoặc ghi| R
    U -->|Hợp lệ| S["Task thành công"]
    J -->|Đã ghi và cập nhật catalog| S
    C -->|Chưa xác nhận được kết quả Docker| R
    C -->|Container thất bại| D{"Có failure.json hợp lệ?"}
    D -->|Có| E["Phân loại bằng mã lỗi trong file"]
    D -->|Thiếu file và exited với mã 75| F["Phân loại lỗi I/O tạm thời"]
    D -->|Thiếu file với kết quả khác| G["Phân loại UNKNOWN_ERROR"]
    D -->|Hồ sơ sai hoặc lỗi đọc| R
    E --> H["Ghi attempt-failure.json và đánh dấu lượt FAILED"]
    F --> H
    G --> H
    H -->|Lỗi ghi| R
    H --> I{"Lỗi retryable và chưa đủ 3 lượt?"}
    I -->|Có| R
    I -->|Không| T["Đánh dấu execution và build FAILED"]
    T -->|Đã ghi| V["AirflowFailException dừng retry"]
    T -->|Lỗi cập nhật| R
    R{"Airflow còn retry?"} -->|Có| W["Chờ 30 giây rồi chạy lại task"]
    W --> A
    R -->|Hết| X["Task Airflow FAILED"]
```

- **Retry** · Airflow cho tối đa hai lần retry sau lần chạy đầu. Catalog cho tối đa ba lượt RECONCILE trong cùng execution. Lượt còn `RUNNING` giữ cùng UUID và có thể đọc lại kết quả Docker đã lưu. Lượt `FAILED` có thể retry được cấp UUID mới nếu còn lượt. [Cấu hình Airflow](../orchestration/dags/bronze_to_silver.py#L88) · [Chọn lượt](../silver/stage_attempts.py#L44)
- **Mã lỗi tạm thời** · `reconcile-documents_IO_TIMEOUT`, `reconcile-documents_CONNECTION_ERROR`, `reconcile-documents_STORAGE_THROTTLED`, `reconcile-documents_STORAGE_UNAVAILABLE`, `reconcile-documents_TEMPORARY_IO_ERROR`. Job dùng exit code `75` khi đọc request gặp lỗi retryable, hoặc khi cả lỗi gốc và lỗi ghi file lỗi đều retryable. Airflow dùng mã I/O tạm thời theo exit code này khi thiếu `failure.json`. [Phân loại](../silver/reconcile_report.py#L28) · [Trả mã thoát](../orchestration/jobs/reconcile_documents.py#L23) · [Đọc kết quả lỗi](../orchestration/pipeline.py#L644)
- **Lỗi cuối của execution** · Lỗi Spark đã xác nhận như schema lệch, locator sai hoặc số lần xuất hiện lệch làm execution và build chuyển sang `FAILED`. Lượt thứ ba thất bại với lỗi retryable dùng mã `RECONCILE_DOCUMENTS_ATTEMPT_BUDGET_EXHAUSTED`. [Kiểm tra dữ liệu](../silver/checks.py#L18) · [Kết thúc execution](../orchestration/pipeline.py#L759)
