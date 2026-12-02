# Workflow: Chuẩn bị lần chạy Bronze

## 1. Overview

- **Purpose** · Tạo hồ sơ cho lần chạy hiện tại để các task sau dùng cùng mã lần chạy và cấu hình nguồn.
- **Trigger** · DAG `bronze_to_silver` được kích hoạt. DAG hiện đặt `schedule=None`.
- **Entry Point** · Task `prepare()` trong DAG. [bronze_to_silver.py](../orchestration/dags/bronze_to_silver.py#L26)
- **Input** · `dag_id`, `run_id`, `dag_run.conf` từ Airflow và file [bronze-source.yaml](../configs/bronze-source.yaml).
- **Output** · `s3:/orchestration/ {run_key}/ context.json` trong bucket MinIO `ops` theo mặc định. Task trả `request_root`, `bronze_run_id` và `airflow_dag_run_id`.

File context.json này chứa gì?
  - dag_id, airflow_dag_run_id, request_root: f'orchestration/{run_key}, settings: config truyền vào, bronze_run_id: f'airflow-{run_key[:32]}', source_config: dict của file yaml

- Nhờ file context này mà nếu sau này có sửa file yaml thì khi chạy lại nó vẫn lấy được đúng cấu hình yaml lúc trước đã dùng.

## 2. Execution Flow

```mermaid
flowchart TD
    A["Airflow chạy task prepare"] --> B["Lấy DAG ID, run ID và cấu hình"]
    B --> C["Kiểm tra cấu hình, tạo run_key"]
    C --> D{"Đã có context.json?"}
    D -->|Chưa| E["Đọc YAML, tạo và đọc lại hồ sơ trên MinIO"]
    D -->|Có| F["Dùng hồ sơ đã lưu"]
    E --> G{"conf khớp settings đã lưu?"}
    F --> G
    G -->|Có| H["Trả request_root và hai mã lần chạy cho pin_source"]
    G -->|Không| I["Báo lỗi cấu hình đã thay đổi"]
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `prepare()` | [bronze_to_silver.py](../orchestration/dags/bronze_to_silver.py) | Lấy thông tin lần chạy từ Airflow. Dùng `{}` nếu lần chạy không có cấu hình. |
| 02 | `prepare_run()` | [pipeline.py](../orchestration/pipeline.py) | Kiểm tra cấu hình, tính mã nhận diện lần chạy và yêu cầu lấy hồ sơ. |
| 03 | `RequestStore.get_or_create()` | [requests.py](../orchestration/requests.py) | Đọc hồ sơ cũ hoặc gọi phần tạo hồ sơ mới. Khi tạo mới, đọc YAML qua `load_config()` rồi ghi JSON vào MinIO. |
| 04 | `prepare_run()` | [pipeline.py](../orchestration/pipeline.py) | Đối chiếu cấu hình với hồ sơ đã lưu và trả ba trường cho task tiếp theo. |

### Example Data

Đầu vào của `prepare_run()` trong một lần chạy minh họa.

```json
{
  "dag_id": "bronze_to_silver",
  "dag_run_id": "manual__2026-11-28T10:00:00+00:00",
  "conf": {"max_concurrent_files": 2}
}
```

Đầu ra chuyển cho `pin_source`. Task này dùng `request_root` để đọc lại `context.json`.

```json
{
  "request_root": "orchestration/77b759d0abe66c1372dcb3169fdb2912c023d573b5398656fa8904bc5ed43363",
  "bronze_run_id": "airflow-77b759d0abe66c1372dcb3169fdb2912",
  "airflow_dag_run_id": "manual__2026-11-28T10:00:00+00:00"
}
```

## 6. Error Handling

```mermaid
flowchart TD
    A["Task prepare gặp lỗi"]
    A --> B["conf có trường lạ hoặc giới hạn sai"]
    A --> C["conf khác settings đã lưu"]
    A --> D["YAML thiếu hoặc sai, hoặc lỗi đọc ghi MinIO"]
    B --> E["prepare_run báo ValueError trước khi ghi hồ sơ"]
    C --> F["prepare_run báo ValueError và giữ hồ sơ cũ"]
    E --> G{"Airflow còn lượt thử lại?"}
    F --> G
    D --> G
    G -->|Có| H["Chờ 30 giây rồi chạy lại task prepare"]
    G -->|Không| I["Đánh dấu task thất bại"]
    H -.->|Nếu vẫn lỗi| A
```

Airflow cho phép tối đa hai lượt thử lại sau lần chạy đầu tiên.
