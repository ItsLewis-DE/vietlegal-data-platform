# Workflow: Chuẩn bị lần thực thi Silver

## 1. Overview

- **Purpose** · Đối chiếu kết quả Bronze đã xác minh, lưu yêu cầu build Silver và đăng ký một lần thực thi trong PostgreSQL.
- **Trigger** · Task `download_ingestion` hoàn thành. [Luồng tải và xác minh Bronze](02c_bronze_download_ingestion_flow.md)
- **Entry Point** · Task `prepare_silver` gọi `prepare_build(pointer)`. [DAG bronze_to_silver](../orchestration/dags/bronze_to_silver.py#L47)
- **Input** · Task dùng `request_root` từ `pointer` để đọc `context.json` và `bronze-result.json` trong bucket `ops`. Từ đó, task đọc `ingestion-plan.json`, báo cáo tải theo `report_ref`, `source-lock.json` và `evidence/file-checks.json` trong bucket `bronze`.
- **Output** · `s3://ops/<request_root>/silver/build-request.json`, các bản ghi trong catalog PostgreSQL và `pointer` mới cho task `source_profile`. `source_profile` sẽ cấp lượt thử cho bước PROFILE và chạy Spark.

### Các trường trong `build-request.json`

- **Định danh** · `record_version`, `kind`, `silver_build_id`, `snapshot_id`, `transform_spec_hash`, `input_fingerprint`, `execution_id`.
- **Lần chạy và bucket** · `bronze_run_id`, `airflow_dag_run_id`, `bronze_bucket`, `silver_bucket`.
- **Hồ sơ Bronze** · `plan_ref`, `plan_sha256`, `report_ref`, `report_sha256`, `source_lock_ref`, `source_lock_sha256`, `file_checks_ref`, `file_checks_sha256`.
- **`inputs`** · Nhóm các tệp theo config. Mỗi mục có `ref`, `config`, `split`, `source_path`, `sha256`, `size_bytes`, `source_reported_schema`, `source_reported_num_rows`. Hash và kích thước lấy từ kết quả đo của Bronze.
- **Mã và cấu hình** · `code` lưu `path` và `sha256` cho mỗi thành phần. `config` và `dependencies` lưu cấu hình xử lý và phiên bản thư viện. Các trường còn lại gồm `spark_version`, `spark_image`, `max_build_attempts`.
- **Đường dẫn đầu ra** · `output_root` là `s3://silver/builds/<silver_build_id>/executions` theo mặc định. `output_prefix` nối thêm `/<execution_id>/` để các bước sau ghi dữ liệu của execution đó.

### Bản ghi PostgreSQL và dữ liệu chuyển sang PROFILE

| Đầu ra | Nội dung |
| --- | --- |
| `catalog.silver_builds` | Định danh build, snapshot, hash cấu hình xử lý, dấu vân tay đầu vào và execution hiện tại. |
| `catalog.transform_runs` | Một lần thực thi cụ thể, gắn với `execution_id`, hồ sơ Bronze, `output_prefix` và trạng thái `RUNNING`. |
| `pointer` trả về | `request_root`, `bronze_run_id`, `airflow_dag_run_id`, `silver_build_id`, `execution_id`, `build_request_ref`, `build_request_sha256`, `decision`, `execution_status`, `pipeline_status`. |

build_request ở đây là file build_request
## 2. Execution Flow

```mermaid
flowchart TD
    A["prepare_silver nhận pointer từ bước tải"] --> B["Đọc context.json, bronze-result.json và hồ sơ Bronze"]
    B --> C["Đối chiếu run ID và hash của kế hoạch, source-lock"]
    C --> D["Tính định danh build và chuẩn bị danh sách tệp đầu vào"]
    D --> E{"Đã có build-request.json?"}
    E -->|Chưa| F["Sinh execution_id và lưu yêu cầu vào MinIO"]
    E -->|Có| G["Đọc lại yêu cầu và execution_id đã lưu"]
    F --> H["Đối chiếu yêu cầu với dữ liệu, mã và cấu hình hiện tại"]
    G --> H
    H --> I["lookup_build kiểm tra báo cáo VERIFIED và dấu vết nguồn"]
    I --> J["BuildCatalog.start đăng ký hoặc đọc lại execution trong PostgreSQL"]
    J --> K{"Execution đang RUNNING?"}
    K -->|Có| L["Trả BUILD_PREPARED cho source_profile"]
    K -->|Không| M["Báo InvalidTransition"]
```

`silver_build_id` nhận diện **build**, được tính từ snapshot và đặc tả xử lý. `execution_id` là UUID của **một lần thực thi**. `input_fingerprint` là hash riêng của kích thước và SHA-256 đã đo cho các tệp đầu vào. Catalog dùng nó để phát hiện đầu vào thay đổi dù định danh build vẫn trùng. [Mã định danh](../silver/identity.py#L47) · [Kiểm tra định danh trong catalog](../silver/builds.py#L113)

### Example Data

Khi lần đầu ghi thành công một build mới, `pointer` trả về có dạng sau. Các chuỗi trong dấu `<...>` là chỗ điền giá trị thực tế.

```json
{
  "request_root": "orchestration/<run_key>",
  "bronze_run_id": "<bronze_run_id>",
  "airflow_dag_run_id": "<airflow_dag_run_id>",
  "silver_build_id": "<silver_build_id>",
  "execution_id": "<execution_id>",
  "build_request_ref": "s3://ops/orchestration/<run_key>/silver/build-request.json",
  "build_request_sha256": "<sha256_cua_build_request>",
  "decision": "BUILD",
  "execution_status": "RUNNING",
  "pipeline_status": "BUILD_PREPARED"
}
```

`decision` là `BUILD` khi mở execution cho build mới, `EXISTING` khi catalog đã có đúng execution đang chạy, hoặc `RETRY` khi mở execution mới cho build đã `FAILED` và còn lượt. `max_build_attempts` mặc định là **3 execution cho mỗi build**, lấy từ `settings.max_attempts` nếu có. [Quyết định của catalog](../silver/builds.py#L113)

## 6. Error Handling

```mermaid
flowchart TD
    A["prepare_silver gặp lỗi"] --> B["Hồ sơ Bronze thiếu, lệch hoặc chưa VERIFIED"]
    A --> C["Yêu cầu đã lưu lệch dữ liệu, mã, cấu hình hoặc UUID"]
    A --> D["Catalog từ chối hoặc gặp lỗi PostgreSQL"]
    B --> E{"Airflow còn lượt thử lại?"}
    C --> E
    D --> E
    E -->|Có| F["Chờ 30 giây rồi chạy lại task"]
    F --> G["Nếu đã lưu yêu cầu, đọc lại cùng execution_id"]
    E -->|Không| H["Task thất bại, source_profile chờ đầu ra thành công"]
```

- **Hồ sơ Bronze** · Task báo lỗi nếu thiếu hồ sơ, tham chiếu sai bucket hoặc lần chạy, hash không khớp, hay báo cáo chưa `VERIFIED`. Task ghi yêu cầu build trước lần đối chiếu báo cáo cuối trong `lookup_build()`, nên `build-request.json` có thể đã tồn tại khi lần kiểm tra đó báo lỗi. [Chuẩn bị build](../orchestration/pipeline.py#L167) · [Kiểm tra báo cáo](../silver/lookup.py#L23)
- **Yêu cầu build đã lưu** · Nếu đầu vào, mã xử lý hoặc cấu hình thay đổi, task báo lỗi và yêu cầu DAG run mới. Nếu MinIO đã lưu yêu cầu nhưng task mất phản hồi, lần thử lại dùng UUID đã lưu. [Đọc và đối chiếu yêu cầu](../orchestration/pipeline.py#L248)
- **Catalog PostgreSQL** · Catalog từ chối khi định danh xung đột, build đang có execution khác chạy hoặc đã hết lượt. Với build đã `SUCCEEDED`, catalog cần hàm xác minh manifest để tái sử dụng. Lời gọi hiện tại truyền `verify_manifest=None`, nên nhánh đó báo `MANIFEST_VERIFIER_REQUIRED`. Nếu PostgreSQL đã ghi execution và task chạy lại với cùng UUID, catalog có thể trả `EXISTING` cho execution còn `RUNNING`. [Catalog](../silver/builds.py#L113)

Khi task này gặp lỗi, Airflow tự động retry lại 2 lần. Airflow kiểm tra có file build-request chưa, nếu có rồi thì đọc lại file đó, lấy exec-id từ file đó. Nếu chưa có exec-id đó thì ghi thêm vào postgres. Nếu đã có exec-id mà exec đó đang RUNNING thì tiếp tục qua task tiếp theo mà k làm gì cả. Nếu mà build đó đã fail rồi mà retry lại thì sẽ raise lỗi.