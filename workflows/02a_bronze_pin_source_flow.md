# Workflow: Chốt phiên bản nguồn Bronze

## 1. Overview

- **Purpose** · Gắn một commit Hugging Face cụ thể với lần chạy Bronze để bước tải luôn dùng đúng phiên bản nguồn.
- **Trigger** · Task `prepare` hoàn thành. [Luồng chuẩn bị](01_prepare_run_flow.md)
- **Entry Point** · Task `pin_source` trong DAG `bronze_to_silver`. [DAG](../orchestration/dags/bronze_to_silver.py)
- **Input** · `request_root` để đọc `bronze_run_id` và `source_config` trong `context.json` ở bucket `ops`.
- **Output** · `s3:/bronze/runs/<bronze_run_id>/source-lock.json` trong bucket `bronze` mặc định. Task chuyển tiếp cùng thông tin lần chạy cho [luồng lập kế hoạch](02b_bronze_plan_ingestion_flow.md).

## 2. Execution Flow

```mermaid
flowchart TD
    A["pin_source đọc context.json"] --> B{"Đã có source-lock.json?"}
    B -->|Có| E["Đọc và kiểm tra hồ sơ đã lưu"]
    B -->|Chưa| C["Tra commit của revision yêu cầu trên Hugging Face"]
    C --> D["Ghi source-lock.json nếu chưa tồn tại"]
    D --> E
    E --> F["Chuyển thông tin lần chạy cho plan_ingestion"]
```

### Example Data

Ví dụ `source-lock.json` khi cấu hình yêu cầu nhánh `main`. Trường `source_revision` giữ SHA của commit đã chốt.

```json
{
  "record_version": 1,
  "run_id": "airflow-77b759d0abe66c1372dcb3169fdb2912",
  "repo_id": "th1nhng0/vietnamese-legal-documents",
  "repo_type": "dataset",
  "requested_revision": "main",
  "source_revision": "0123456789abcdef0123456789abcdef01234567",
  "scope": "current_v1",
  "configs": ["metadata", "content", "relationships"],
  "resolved_at": "2026-11-28T10:00:00+00:00",
  "status": "SOURCE_PINNED"
}
```

## 6. Error Handling

```mermaid
flowchart TD
    A["Task pin_source gặp lỗi"] --> B["Thiếu context hoặc cấu hình nguồn sai"]
    A --> C["Commit không hợp lệ hoặc source-lock không khớp"]
    A --> D["Lỗi gọi Hugging Face hoặc đọc ghi MinIO"]
    B --> E{"Airflow còn lượt thử lại?"}
    C --> E
    D --> E
    E -->|Có| F["Chờ 30 giây rồi chạy lại pin_source"]
    E -->|Không| G["Task thất bại, plan_ingestion chưa chạy"]
```

Airflow cho phép tối đa hai lượt thử lại sau lần chạy đầu tiên. Nếu đã có `source-lock.json` hợp lệ, lần thử lại dùng commit ghi trong hồ sơ đó.
