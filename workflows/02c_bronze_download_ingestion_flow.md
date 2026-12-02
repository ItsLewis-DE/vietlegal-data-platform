# Workflow: Tải và xác minh dữ liệu Bronze

## 1. Overview

- **Purpose** · Tải ba tệp Parquet theo kế hoạch và xác minh bản lưu trên MinIO.
- **Trigger** · Task `plan_ingestion` hoàn thành. [Luồng lập kế hoạch](02b_bronze_plan_ingestion_flow.md)
- **Entry Point** · Task `download_ingestion`. [DAG](../orchestration/dags/bronze_to_silver.py)
- **Input** · Thông tin lần chạy từ task trước, `source-lock.json` và `ingestion-plan.json` trong bucket `bronze`. Nếu đã có kết quả thành công trong `bronze-result.json`, task dùng lại kết quả đó.
- **Output** ·

```text
s3://bronze/runs/<bronze_run_id>/metadata/metadata.parquet
s3://bronze/runs/<bronze_run_id>/content/content.parquet
s3://bronze/runs/<bronze_run_id>/relationships/relationships.parquet
```

**Hồ sơ của từng attempt**

```text
s3://bronze/runs/<bronze_run_id>/evidence/attempts/<attempt_id>.json
```

Key: 
```text
check_version:
run_id:
plan_sha256:
config:
attempt:
attempt_id:
status:
started_at:
source_revision:
repo_id:
split:
source_path:
storage_path:
expected_size_bytes:
expected_sha256:
checksum_algorithm:
stage:
finished_at:
retryable:
verification_status:        (khi xác minh thành công)
reused:                     (khi đã xác minh hoặc kiểm tra footer)
actual_size_bytes:          (khi có kết quả đo)
actual_sha256:              (khi đã tính xong hash)
parquet_footer_readable:    (khi đọc footer thành công)
observed_num_rows:          (khi đọc footer thành công)
observed_num_row_groups:    (khi đọc footer thành công)
observed_schema:            (khi đọc footer thành công)
  - name:
    type:
    nullable:
verification_scope:         (khi đọc footer thành công)
all_rows_scanned:           (khi đọc footer thành công)
download:                   (khi bắt đầu tải từ nguồn)
  actual_size_bytes:
  actual_sha256:            (khi đã tính xong hash)
error_code:                 (khi gặp lỗi)
destination_check:          (khi có kết quả đo object đích lúc lỗi)
  actual_size_bytes:
  actual_sha256:            (khi đã tính xong hash)
failed_payload_ref:         (khi footer không đọc được và lưu payload thành công)
```

Khi file tải về có footer Parquet không đọc được và việc lưu bằng chứng thành công, nội dung file được lưu tại:

```text
s3://bronze/runs/<bronze_run_id>/evidence/failed/<attempt_id>/payload
```

**Báo cáo tổng hợp của lượt tải**

```text
s3://bronze/runs/<bronze_run_id>/evidence/checks/<execution_id>.json
```

File này được ghi khi lượt tải xử lý xong các tệp và có thể mang trạng thái `VERIFIED` hoặc `FAILED`.

```text
check_version:
stage:
status:
run_id:
execution_id:
source_revision:
plan_ref:
plan_sha256:
source_lock_sha256:
storage:
  backend:
  bucket:
  runs_prefix:
started_at:
finished_at:
files:
  - config:
    split:
    source_path:
    storage_path:
    expected_size_bytes:
    expected_sha256:
    checksum_algorithm:
    verification_status:
    attempt_refs:           (khi đã vào vòng lặp attempt)
    reused:                 (khi xác minh thành công)
    actual_size_bytes:      (khi có kết quả đo thành công)
    actual_sha256:          (khi có kết quả đo thành công)
    parquet_footer_readable:
    observed_num_rows:
    observed_num_row_groups:
    observed_schema:
      - name:
        type:
        nullable:
    verification_scope:
    all_rows_scanned:
    check_version:          (khi kết quả lấy từ attempt thành công)
    run_id:
    plan_sha256:
    attempt:
    attempt_id:
    status:
    started_at:
    source_revision:
    repo_id:
    stage:
    finished_at:
    retryable:              (có thể có khi thành công hoặc thất bại)
    download:               (nếu attempt thành công đã tải từ nguồn)
      actual_size_bytes:
      actual_sha256:
    error_code:             (khi thất bại)
    local_path:             (khi tệp xử lý thất bại)
```

Khi cả ba tệp đạt `VERIFIED`, code tạo thêm file tổng hợp với cùng cấu trúc:

```text
s3://bronze/runs/<bronze_run_id>/evidence/file-checks.json
```

File này được ghi theo điều kiện chỉ tạo khi chưa tồn tại. Trên lần chạy lại, file đã có được kiểm tra và dùng lại, nên nội dung có thể thuộc một lượt tổng hợp trước đó.

**Kết quả lưu tại bucket ops**

```text
s3://ops/<request_root>/bronze-result.json
```

File được tạo khi lượt tải trả về `VERIFIED`. Các key của file gồm:

```text
bronze_run_id:
plan_ref:
report_ref:
```

**Giá trị trả cho task tiếp theo**

```text
request_root:
bronze_run_id:
airflow_dag_run_id:
plan_ref:
report_ref:
```

## 2. Execution Flow

```mermaid
flowchart TD
    A["Đọc context.json"] --> B{"Đã có bronze-result.json?"}
    B -->|Có| J["Chuyển plan_ref và report_ref cho prepare_silver"]
    B -->|Chưa| C["Kiểm tra kế hoạch và xử lý từng tệp"]
    C --> D{"Trạng thái tệp trên MinIO?"}
    D -->|Đã xác minh| G["Dùng lại tệp"]
    D -->|Chưa có| E["Tải vào tệp tạm, kiểm tra kích thước, SHA-256 và footer Parquet"]
    D -->|Kiểm tra lỗi| K["Xử lý theo nhánh lỗi của tệp"]
    E --> F["Ghi lên MinIO rồi đọc lại để kiểm tra kích thước và SHA-256"]
    F --> H{"Cả ba tệp đều VERIFIED?"}
    G --> H
    H -->|Có| I["Lưu báo cáo, file-checks.json và bronze-result.json"]
    I --> J
    H -->|Không| L["Ghi báo cáo FAILED và báo lỗi cho Airflow"]
```


## 6. Error Handling

### 6.1. Xử lý lỗi của từng tệp

```mermaid
flowchart TD
    A["Kiểm tra object đích trước vòng lặp attempt"] --> B{"Kích thước, hash và footer đều đạt?"}
    B -->|Có| C["Trả kết quả VERIFIED, reused=True"]
    B -->|Chưa có object hoặc có lỗi được bắt| D{"Còn số attempt để xét?"}
    D -->|Hết| Z["Trả kết quả tệp thất bại"]
    D -->|Còn| E{"Đã có JSON kết quả của attempt này?"}
    E -->|Có| F{"plan_sha256 khớp?"}
    F -->|Không| Y["Báo ValueError lên task"]
    F -->|Có| G{"Kết quả cũ FAILED và retryable=False?"}
    G -->|Có| Z
    G -->|Không, kể cả VERIFIED| D
    E -->|Chưa| H["Kiểm tra lại MinIO, tải và upload nếu cần"]
    H -->|Đạt| I["Lưu hồ sơ VERIFIED rồi trả kết quả tệp"]
    H -->|Lỗi được bắt| J["Phân loại lỗi và lưu hồ sơ FAILED"]
    J --> K{"retryable=True và còn lượt?"}
    K -->|Có| L["Chờ theo backoff rồi xét attempt kế tiếp"]
    L --> D
    K -->|Không| Z
```
