# Workflow: Khảo sát chất lượng dữ liệu nguồn

## 1. Overview

- **Purpose** · Dùng Spark để đọc ba tệp Parquet đã xác minh ở Bronze và đo chất lượng dữ liệu trước khi xử lý ở Silver.
- **Trigger** · Task `prepare_silver` hoàn thành và trả `pointer` có `pipeline_status = BUILD_PREPARED`. [Luồng chuẩn bị Silver](03_silver_build_flow.md)
- **Entry Point** · Task `source_profile(pointer)` gọi `run_source_profile()`. [DAG bronze_to_silver](../orchestration/dags/bronze_to_silver.py#L54)
- **Input** · pointer được trả về của task trước.
- **Output** · Gồm các file json, checkpoint trên minio và trả giá trị này cho task tiếp theo: **pointer, 'profile_status': 'SUCCEEDED',
            'profile_completion_ref': artifact['ref'], 'profile_completion_sha256': artifact['sha256'],
            'pipeline_status': 'SOURCE_PROFILE_COMPLETE'

### Đường dẫn và các trường đầu ra

Mỗi lượt có thư mục riêng tại `s3://ops/silver-profile/<silver_build_id>/<execution_id>/<stage_attempt_id>/`. Trong bảng, nhóm **định danh Docker** gồm `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`.

| File | Các trường chính |
| --- | --- |
| `request.json` | `record_version`, `stage`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `attempt_no`, `snapshot_id`, `input_fingerprint`, `bronze_run_id`, `bronze_bucket`, `build_request_ref`, `build_request_sha256`, `inputs`, `code`, `config`, `dependencies`, `spark_version`, `spark_image`, `output_key`. |
| `container.json` | Định danh Docker và `container_id`. Airflow lưu để tìm lại đúng container khi retry. |
| `container-result.json` | Các trường của `container.json` cùng `container_state`, `exit_code`. Airflow ghi khi container ở trạng thái `exited` hoặc `dead`. |
| `metadata.json`, `content.json`, `relationships.json` | Khi khảo sát thành công, mỗi báo cáo có `stage`, `config`, `status`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `input_fingerprint`, `request_sha256`, `input_files`, `started_at`, `finished_at`, `source_schemas`, `schema`, `row_count`, `columns`, `keys`, `count_check`, `warnings`, `blocking_errors`, `percentiles`, `full_value_scan`. Báo cáo lỗi có thể thiếu các số liệu chưa tính được. |
| `summary.json` | `stage`, `status`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `input_fingerprint`, `request_sha256`, `finished_at`, `reports`. Mỗi mục trong `reports` có `ref` và `sha256` của báo cáo tương ứng. |
| `completion.json` | `record_version`, `stage`, `status`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `attempt_no`, `snapshot_id`, `input_fingerprint`, `build_request_ref`, `build_request_sha256`, `spark_image`, `spark_version`, `request_ref`, `request_sha256`, `code_sha256`, `config_sha256`, `dependencies_sha256`, `container_id`, `container_state`, `exit_code`, `container_result_ref`, `container_result_sha256`. |
| `failure.json` | Nếu Spark ghi được lỗi, file có `record_version`, `stage`, `status`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_sha256`, `error_code`, `retryable`, `exception_type`. Lỗi `ProfileFailure` có thêm `config`, `blocking_errors`. |
| `attempt-failure.json` | Định danh Docker cùng `container_id`, `container_state`, `exit_code`, `container_result_ref`, `container_result_sha256`, `job_failure_ref`, `job_failure_sha256`, `job_failure`, `error_code`, `retryable`. Ba trường `job_failure*` là `null` nếu thiếu `failure.json`. |

## 2. Execution Flow

```mermaid
flowchart TD
    A["source_profile nhận pointer từ prepare_silver"] --> B["Đọc context và đối chiếu build-request với pointer"]
    B --> C["Xét lượt PROFILE gần nhất của execution"]
    C -->|Đã thành công| D["Xác minh checkpoint đã lưu"]
    C -->|Đang RUNNING| E["Dùng lại lượt đang có"]
    C -->|Chưa có lượt hoặc lỗi tạm thời còn lượt| F["Tạo lượt PROFILE với UUID mới"]
    C -->|Đã xác nhận lỗi cuối| X["Xử lý lỗi kết thúc execution"]
    E --> G["Tạo hoặc đọc request.json, gắn ref và hash vào catalog"]
    F --> G
    G --> H["Dùng kết quả Docker đã lưu hoặc tạo / theo dõi container Spark"]
    H -.-> I["Spark đọc metadata, content, relationships và ghi báo cáo"]
    H --> J{"Container exited với exit code 0?"}
    J -->|Có| K["Kiểm tra hồ sơ Docker và ghi completion.json"]
    J -->|Không| Y["Xác nhận và phân loại lỗi của lượt PROFILE"]
    K --> L["Đánh dấu lượt PROFILE SUCCEEDED trong PostgreSQL"]
    D --> M["Trả SOURCE_PROFILE_COMPLETE cho source_lineage"]
    L --> M
```

Spark xử lý lần lượt `metadata` → `content` → `relationships` và dừng ở config đầu tiên gặp lỗi chặn. Báo cáo thống kê schema, số dòng, giá trị null, chuỗi rỗng hoặc chỉ chứa khoảng trắng, UTF-8 lỗi, độ dài chuỗi, khóa thiếu và khóa trùng. Khóa thiếu hoặc trùng được ghi cảnh báo. Bước này chỉ ghi hồ sơ JSON. [Logic khảo sát](../silver/jobs/profile.py#L31)

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `source_profile()` | [DAG](../orchestration/dags/bronze_to_silver.py#L54) | Nhận `pointer` và gọi logic điều phối. |
| 02 | `run_source_profile()` | [pipeline.py](../orchestration/pipeline.py#L423) | Kiểm tra SHA-256, build ID và execution ID của yêu cầu build. Xét lượt PROFILE gần nhất. |
| 03 | `prepare_profile_attempt()` · `get_or_start_attempt()` | [pipeline.py](../orchestration/pipeline.py#L290) · [stage_attempts.py](../silver/stage_attempts.py#L44) | Chọn hoặc tạo lượt trong `catalog.stage_attempts`, lưu yêu cầu và gắn ref, hash. Với lượt đã thành công, xác minh checkpoint để trả lại kết quả. |
| 04 | `run_profile_container()` | [spark_adapter.py](../orchestration/spark_adapter.py#L15) | Tìm hoặc tạo container `rag-silver-<stage_attempt_id>`, lưu container ID và exit code. |
| 05 | `main()` · `profile_all()` | [source_profile.py](../orchestration/jobs/source_profile.py#L11) · [profile.py](../silver/jobs/profile.py#L142) | Spark kiểm tra phiên bản, đọc Parquet và ghi báo cáo từng config. Ghi `summary.json` khi cả ba config thành công. |
| 06 | `record_profile_success()` · `publish_completion()` | [pipeline.py](../orchestration/pipeline.py#L347) · [profile_report.py](../silver/profile_report.py#L144) | Xác minh `container.json` và `container-result.json`, ghi `completion.json`, rồi cập nhật catalog. |

## 4. Data Flow

| Từ | Đến | Dữ liệu chuyển tiếp |
| --- | --- | --- |
| `prepare_silver` | Điều phối PROFILE | `pointer` trỏ đến yêu cầu build và xác định execution đang chạy. |
| Điều phối PROFILE | Spark | Đường dẫn `request.json`, `execution_id` và `stage_attempt_id`. Spark lấy URI các tệp Bronze từ `inputs` trong yêu cầu. |
| Spark và Docker | MinIO `ops` | Spark ghi báo cáo. Airflow lưu định danh và kết quả container rồi dùng chúng để xác nhận checkpoint. |
| Điều phối PROFILE | PostgreSQL và `source_lineage` | Catalog lưu `SUCCEEDED`, `checkpoint_ref` và `checkpoint_sha256` cho lượt PROFILE. `source_lineage` đối chiếu lượt và checkpoint này trước khi tạo lượt LINEAGE. Build và execution vẫn `RUNNING`. |

### Example Data

Khi thành công, task giữ các trường của `pointer` đầu vào và thêm hoặc cập nhật các trường sau.

```json
{
  "stage_attempt_id": "<profile_attempt_uuid>",
  "attempt_no": 1,
  "profile_status": "SUCCEEDED",
  "profile_request_ref": "s3://ops/silver-profile/<silver_build_id>/<execution_id>/<profile_attempt_uuid>/request.json",
  "profile_request_sha256": "<sha256>",
  "profile_completion_ref": "s3://ops/silver-profile/<silver_build_id>/<execution_id>/<profile_attempt_uuid>/completion.json",
  "profile_completion_sha256": "<sha256>",
  "spark_image": "<spark_image>",
  "pipeline_status": "SOURCE_PROFILE_COMPLETE"
}
```

## 6. Error Handling

```mermaid
flowchart TD
    A["source_profile gặp lỗi"] --> B{"Đã có kết quả Docker hợp lệ xác nhận container thất bại?"}
    B -->|Chưa| C["Airflow xử lý lỗi task theo số retry còn lại"]
    B -->|Có| D["Đọc failure.json nếu có và phân loại lỗi"]
    D -->|Hồ sơ lệch hoặc chưa ghi được trạng thái| C
    D -->|Ghi thành công| E["Lưu attempt-failure.json và đánh dấu lượt PROFILE FAILED"]
    E --> F{"Lỗi được thử lại và attempt_no nhỏ hơn 3?"}
    F -->|Có| G["Ném ProfileRetryRequired"]
    F -->|Không| H["Đánh dấu execution và build FAILED"]
    H -->|Lỗi khi cập nhật catalog| C
    H -->|Cập nhật thành công| I["Ném AirflowFailException để dừng retry"]
    C -->|Còn retry| J["Chạy lại task và đối chiếu trạng thái đã lưu"]
    C -->|Hết retry| K["Task Airflow thất bại"]
    G -->|Còn retry| L["Chạy lại task, tạo lượt PROFILE mới cho cùng execution"]
    G -->|Hết retry| K
```

- **Lỗi Spark được thử lại** · Chỉ các mã `PROFILE_IO_TIMEOUT`, `PROFILE_CONNECTION_ERROR`, `PROFILE_STORAGE_THROTTLED` và `PROFILE_STORAGE_UNAVAILABLE` cho phép mở lượt PROFILE mới sau khi lượt hiện tại đã được xác nhận `FAILED`. Mỗi execution có tối đa **3 lượt PROFILE**. Nếu lượt thứ ba gặp lỗi loại này, execution và build nhận mã `SOURCE_PROFILE_ATTEMPT_BUDGET_EXHAUSTED`. [Phân loại lỗi](../silver/profile_errors.py#L6) · [Giới hạn lượt](../orchestration/pipeline.py#L407)
- **Lỗi Spark kết thúc execution** · Thiếu cột bắt buộc, UTF-8 lỗi, lệch số dòng theo cấu hình hoặc Spark sai phiên bản sẽ chặn bước PROFILE. Nếu Docker xác nhận thất bại và `failure.json` vắng mặt, mã mặc định là `SOURCE_PROFILE_UNKNOWN_ERROR`. PostgreSQL cập nhật execution và build sang `FAILED` trong cùng giao dịch. [Ghi lỗi PROFILE](../orchestration/pipeline.py#L361) · [Cập nhật catalog](../silver/builds.py#L237)
- **Lỗi khi điều phối** · Ví dụ mất kết nối MinIO hoặc PostgreSQL, hay quá 2 giờ chờ mà container vẫn chạy. Airflow có **2 lần retry sau lần chạy đầu**, cách nhau 30 giây. Nếu lượt còn `RUNNING`, task dùng lại UUID cũ và tiếp tục từ hồ sơ đã lưu hoặc container hiện có. Nếu cập nhật lỗi cuối bị gián đoạn, lượt retry đối chiếu bản ghi đã lưu và có thể hoàn tất việc đánh dấu build lỗi. Khi Airflow hết retry do lỗi điều phối, trạng thái catalog phụ thuộc vào lần cập nhật đã ghi thành công. [Theo dõi Docker](../orchestration/spark_adapter.py#L97) · [Khôi phục trạng thái PROFILE](../orchestration/pipeline.py#L423) · [Cấu hình retry](../orchestration/dags/bronze_to_silver.py#L54)
