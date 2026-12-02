# Workflow: Lập kế hoạch tải Bronze

## 1. Overview

- **Purpose** · Xác định ba tệp cần tải tại commit đã chốt, kèm đường dẫn đích, kích thước và SHA-256 dự kiến.
- **Trigger** · Task `pin_source` hoàn thành. [Luồng chốt nguồn](02a_bronze_pin_source_flow.md)
- **Entry Point** · Task `plan_ingestion`. [DAG](../orchestration/dags/bronze_to_silver.py)
- **Input** · `source-lock.json` trong bucket `bronze` và giới hạn tải trong `context.json`. Mặc định tải một tệp cùng lúc, với tối đa ba lượt xử lý mỗi tệp.
- **Output** · `s3://bronze/runs/<bronze_run_id>/ingestion-plan.json` trong bucket `bronze` mặc định. Task chuyển tiếp cùng thông tin lần chạy cho [luồng tải và xác minh](02c_bronze_download_ingestion_flow.md).

### Các trường trong `ingestion-plan.json`

- `plan_version` = `2`
- `ingestion_contract_version` = `"bronze-v1"`
- `status` = `"PLANNED"`
- `run_id` = `source["run_id"]`
- `repo_id` = `source["repo_id"]`
- `repo_type` = `source["repo_type"]`
- `source_revision` = `source["source_revision"]`
- `scope` = `source["scope"]`
- `configs` = `source["configs"]`
- `source_lock_ref` = `store.uri(store.key(source["run_id"], "source-lock.json"))`
- `source_lock_sha256` = `source_hash`
- `metadata_source` = `"huggingface_hub.HfApi.dataset_info(files_metadata=True)"`
- `source_metadata` = `metadata`
  - `source_revision`
  - `files[]` · `source_path`, `size_bytes`, `lfs_size_bytes`, `lfs_sha256`
  - `card_configs[]` · `config_name`, `data_files[]` (gồm `split`, `path`)
  - `card_dataset_info` · Mỗi mục có `config_name`, `features[]` (gồm `name`, `dtype`) và `splits[]` (gồm `name`, `num_examples`). Các trường khác của dataset card được giữ nguyên.
- `files` = `files`. Mỗi mục là kế hoạch tải của một tệp.
  - `config`
  - `split`
  - `source_path`
  - `storage_path`
  - `expected_size_bytes`
  - `expected_sha256`
  - `checksum_algorithm`
  - `checksum_source`
  - `source_reported_num_rows`
  - `source_reported_schema[]` · `name`, `dtype`
- `total_expected_size_bytes` = `sum(item["expected_size_bytes"] for item in files)`
- `download_policy` = `policy`
  - `max_concurrent_files`
  - `max_attempts_per_file`
- `storage`
  - `backend` = `"s3"`
  - `bucket` = `store.bucket`
  - `runs_prefix` = `store.runs_prefix`
- `planned_at` · Thời điểm lập kế hoạch theo UTC.

## 2. Execution Flow

```mermaid
flowchart TD
    A["Đọc context.json và source-lock.json"] --> B{"Đã có ingestion-plan.json?"}
    B -->|Có| E["Kiểm tra kế hoạch khớp hồ sơ nguồn và giới hạn tải"]
    B -->|Chưa| C["Lấy metadata của ba tệp tại commit đã chốt"]
    C --> D["Lập kế hoạch và lưu ingestion-plan.json"]
    D --> E
    E --> F["Chuyển thông tin lần chạy cho download_ingestion"]
```

## 6. Error Handling

```mermaid
flowchart TD
    A["Task plan_ingestion gặp lỗi"] --> B["Thiếu source-lock hoặc source-lock đã thay đổi"]
    A --> C["Thiếu metadata tệp hoặc kế hoạch cũ không khớp"]
    A --> D["Lỗi gọi Hugging Face hoặc đọc ghi MinIO"]
    B --> E{"Airflow còn lượt thử lại?"}
    C --> E
    D --> E
    E -->|Có| F["Chờ 30 giây rồi chạy lại plan_ingestion"]
    E -->|Không| G["Task thất bại, download_ingestion chưa chạy"]
```

Airflow cho phép tối đa hai lượt thử lại sau lần chạy đầu tiên. Khi kế hoạch cũ không khớp hồ sơ nguồn hoặc giới hạn tải, task báo lỗi và giữ nguyên kế hoạch đã lưu.
