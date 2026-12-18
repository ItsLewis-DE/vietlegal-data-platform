# Publish Silver · P3-07

## 1. Mục đích

Task `publish_silver` chốt đầu ra của một Silver build. Các task Spark đã ghi
Parquet ở từng thư mục attempt. Task này tập hợp thông tin từ các checkpoint
vào một file JSON, sau đó cập nhật PostgreSQL. Nó không di chuyển hay đọc lại
các file Parquet.

## 2. Luồng Airflow

```mermaid
flowchart TD
    A[prepare_silver] --> B{silver_path}
    B -->|RUNNING| C[source_profile → source_lineage → normalize_metadata]
    C --> D[reconcile_documents → resolve_relationships]
    D --> E{Có parse_mode?}
    E -->|sample hoặc full| F[parse_documents]
    E -->|Không| G[publish_silver]
    F --> G
    G --> H[Ghi hoặc lấy lại silver-manifest.json]
    H --> I[BuildCatalog.succeed]
    I --> J[Trả pointer SILVER_PUBLISHED]
    B -->|REUSED hoặc SUCCEEDED| K[publish_silver chuyển tiếp pointer đã xác minh]
    K --> J
```

[prepare_build](../orchestration/pipeline.py#L181) tính định danh build và gọi
`lookup_build`. Khi catalog gặp build đã thành công, nó xác minh manifest
trước khi trả về. [DAG](../orchestration/dags/bronze_to_silver.py) chọn nhánh
theo `execution_status` vì khi gọi lại cùng execution, `decision` có thể là
`EXISTING` ở cả hai nhánh.

| Lần chạy | Task Spark | Manifest |
|---|---|---|
| Build mới, không truyền `parse_mode` | Đến P2-05 | `selection.parse_mode = disabled`, không có dữ liệu parse |
| Build mới, `sample` | Qua P3-05 trên tập mẫu | Ghi thông tin tập mẫu và thống kê parse |
| Build mới, `full` | Qua P3-05 trên toàn bộ documents | Ghi phạm vi full và thống kê parse |
| DAG mới, build đã thành công | Bỏ qua toàn bộ Spark Silver | Execution mới `REUSED` trỏ đến manifest của execution đã tạo dữ liệu |
| Chạy lại prepare của execution đã hoàn thành | Bỏ qua toàn bộ Spark Silver | Giữ nguyên execution và manifest |

Các bước Bronze vẫn chạy trước khi tra build. `publish_silver` là điểm chung
của hai nhánh. Trigger rule `none_failed_min_one_success` cho phép các task
bị skip theo thiết kế. Lỗi upstream chặn publish. Nếu build đã bật parse
nhưng thiếu pointer của P3-05 thì task báo lỗi, không tự hạ xuống P2-05.

## 3. Manifest trên MinIO

```text
s3://silver/builds/<silver_build_id>/executions/<execution_id>/silver-manifest.json
```

Bucket lấy từ build request. [publish_manifest](../silver/manifest.py) nhận
pointer cuối cùng của nhánh tạo dữ liệu. Nó đọc từng `completion.json`
theo đúng URI đã truyền qua XCom, không dò các thư mục attempt.

| Trường | Nội dung |
|---|---|
| `silver_build_id`, `execution_id`, `bronze_run_id` | Build và lần chạy đã tạo dữ liệu |
| `snapshot_id`, `input_fingerprint`, `inputs` | Nguồn Bronze và số đo đầu vào |
| `build_request_ref`, `build_request_sha256` | Tham chiếu đến cấu hình đã chốt |
| `transform_spec_hash`, `code`, `config`, `dependencies` | Phiên bản xử lý |
| `selection`, `parser`, `parser_regression_status` | Phạm vi, phiên bản parser và trạng thái đánh giá |
| `stages` | ID attempt, URI và SHA-256 của checkpoint, report nếu có. `stages.parse.counts` giữ số lượng parsed, skipped và failed |
| `outputs` | Thông tin dataset lấy từ checkpoint, gồm prefix, schema, số dòng, danh sách file và hash |

Các khóa trong `outputs` gồm `lineage`, `normalized_metadata`, `documents`,
`source_dispositions`, `document_quarantine`, `relationships` và
`relationship_quarantine`. Khi có parse, thêm `build_documents` và
`parse_artifacts`. P3-08 có thể đọc danh sách file từ `outputs.documents.files`.

P3-06 đang tạm hoãn. `NOT_EVALUATED` cho biết chưa chấm parser bằng nhãn.
`NOT_APPLICABLE` áp dụng cho build không chạy parser.

## 4. PostgreSQL và retry

[BuildCatalog.succeed](../silver/builds.py#L260) xác minh URI, hash và định
danh manifest rồi cập nhật `catalog.transform_runs` và `catalog.silver_builds`
trong cùng transaction. Cả hai nhận trạng thái `SUCCEEDED`, `silver_manifest_ref`
và `silver_manifest_sha256`. Projection vẫn chờ P3-08.

| Lỗi | Khi Airflow gọi lại publish |
|---|---|
| MinIO chưa lưu file | Tạo manifest theo cùng build request và checkpoint |
| MinIO đã lưu nhưng mất phản hồi hoặc PostgreSQL chưa commit | Dùng lại file nếu khớp các tham chiếu trong pointer, không tạo attempt mới |
| PostgreSQL đã commit nhưng mất phản hồi | Gọi lại `succeed` với cùng URI và hash, giữ kết quả đã lưu |
| Manifest đã công bố bị mất hoặc sai hash | Catalog từ chối reuse, không tự ghi đè |

Nếu hết lượt retry do lỗi kết nối khi publish và build vẫn `RUNNING`, khắc phục
kết nối rồi clear riêng `publish_silver` trong DAG run cũ. DAG run mới không
tự tiếp quản execution còn chạy.

**Giới hạn** · Publish và reuse tin vào kết quả kiểm tra dữ liệu của từng
stage. Thay đổi hoặc xóa Parquet sau khi stage thành công có thể chỉ được
phát hiện khi bên sử dụng đọc dữ liệu.

## 5. Pointer trả về

Ví dụ rút gọn khi E2 dùng lại dữ liệu do E1 tạo.

```json
{
  "silver_build_id": "B1",
  "execution_id": "E2",
  "execution_status": "REUSED",
  "silver_manifest_ref": "s3://silver/builds/B1/executions/E1/silver-manifest.json",
  "silver_manifest_sha256": "<sha256>",
  "pipeline_status": "SILVER_PUBLISHED"
}
```

Bước tiếp theo đọc `silver_manifest_ref` trực tiếp. Không tự suy ra đường dẫn từ E2.
