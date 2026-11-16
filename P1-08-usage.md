# P1-08 — DAG Bronze → Silver catalog

Phạm vi đã chốt: nối Airflow với Bronze và P1-07 để chuẩn bị metadata,
chưa chạy transform Silver nghiệp vụ. Không tạo hoặc chạy test trong lượt này.
Chưa build image, chạy Docker, trigger DAG hoặc kết nối database/MinIO thật.

## Luồng

```text
prepare → pin_source → plan_ingestion → download_ingestion → prepare_silver
```

- Trigger thủ công DAG `bronze_to_silver`, `max_active_runs=1`, `catchup=False`.
- XCom chỉ chứa ID, URI và quyết định nhỏ. Plan và report được đọc từ MinIO.
- Không có task revalidation Bronze riêng.
- `prepare_silver` gọi `lookup_build()` đã có, không viết lại logic P1-07.
- DAG thành công có nghĩa metadata đã chuẩn bị. Kết quả cuối ghi rõ
  `pipeline_status=AWAITING_SILVER_TRANSFORM`, `transform_launched=false`.
- Build/execution mới vẫn `RUNNING`: chưa có output nên không gọi `succeed()`.
  Không đánh dấu SUCCEEDED bằng manifest giả hoặc callback luôn trả True.
- Spec dùng `stage=P1-08_METADATA_ONLY` để tách khỏi build của parser thật sau này.

## Trước khi bạn chạy

1. Database phải có hai bảng catalog theo schema P1-04 hiện tại. DAG không tự
   tạo hoặc ALTER bảng. Không chạy script upgrade legacy xóa provenance execution.
2. Thêm vào `.env` (tự chọn mật khẩu, không commit):

   ```dotenv
   MINIO_BRONZE_USER=rag-bronze
   MINIO_BRONZE_PASSWORD=<mat-khau-do-ban-dat>
   ```

   Các password Silver/Airflow đã có vẫn dùng như cũ. Tài khoản Bronze mới chỉ
   đọc/ghi bucket Bronze; tài khoản Silver đọc Bronze, ghi request vào bucket ops.
   Scheduler dùng các tài khoản ứng dụng; không truyền MinIO root vào task.
3. Build lại image Airflow, áp dụng bootstrap user MinIO và cập nhật services:

   ```bash
   docker compose build airflow-scheduler
   docker compose run --rm minio-init
   docker compose up -d airflow-api airflow-scheduler airflow-dag-processor
   ```

   Đây là lệnh để bạn thực hiện; chưa được chạy trong lượt triển khai.

## Trigger

Từ UI bật DAG `bronze_to_silver`, chọn Trigger DAG. Configuration `{}` tạo
Bronze ID mới, xác định từ DAG ID và DAG run ID. Không phụ thuộc task try number.

Dùng Bronze run có sẵn:

```json
{"bronze_run_id": "minio-check-20261109-b422bc71"}
```

Run có sẵn phải có source-lock và plan. Nếu đã có file-checks thành công,
task đọc report gốc qua execution ID trong file-checks và tin kết quả VERIFIED;
không gọi lại download chỉ để kiểm tra Parquet. Nếu chưa có file-checks, gọi
download với đúng Bronze ID cũ để tiếp tục theo ngân sách attempt còn lại.

Các tùy chọn được nhận:

```json
{"max_attempts": 3, "max_concurrent_files": 1, "max_attempts_per_file": 3}
```

Hai tùy chọn download áp dụng khi tạo plan mới. Với run có sẵn, kế hoạch đã lưu
quyết định ngân sách; không thay plan bằng tham số của DAG.

## ID và retry

Hồ sơ bền vững nằm ở:

```text
s3://ops/orchestration/<hash-dag-id-va-dag-run-id>/
    context.json
    bronze-result.json
    silver/attempt-001.json
    silver/attempt-001-prepared.json
```

Bucket ops có thể cấu hình bằng `MINIO_OPS_BUCKET`.

- `context.json`: cố định Bronze ID, source config và tham số của DAG run.
- `bronze-result.json`: chỉ lưu sau VERIFIED, cố định `plan_ref` và `report_ref`.
- `attempt-NNN.json`: cố định execution UUID và thông tin của request trước
  khi gọi catalog. Conditional PUT chọn một request, các lần gọi đọc lại nó.
- `attempt-NNN-prepared.json`: bằng chứng metadata đã chuẩn bị; không phải
  manifest/output Silver và không phải xác nhận job đã chạy.

Task bị mất phản hồi sau INSERT: retry đọc cùng request, dùng cùng UUID và nhận
EXISTING. Không tạo thêm execution, không tự khởi chạy Spark.

Nếu execution cũ đã được ghi FAILED, bước chuẩn bị chuyển sang attempt kế tiếp
với UUID mới; vẫn tuân theo `max_attempts` ở catalog. DAG metadata-only này không
tự gọi fail() vì chưa có job transform để xác nhận thất bại.

Trigger DAG mới có context và UUID riêng; Silver build ID vẫn tính từ snapshot
và code/config. Nếu build cũ còn RUNNING, catalog chặn execution mới. Đây là
giới hạn dự kiến khi chưa có transform để hoàn tất build; không tự takeover,
reset hoặc xóa lịch sử để chạy tiếp.

Thay code/config sau khi request đã lưu sẽ bị chặn; dùng image cố định cho lượt
DAG đó, hoặc tạo DAG run mới. Clear task không làm đổi Bronze ID hay request cũ.

## Spark và reuse

`orchestration/spark_adapter.py` cung cấp factory DockerOperator để gắn job thật
sau này: nhận job path, request URI, execution ID và môi trường theo vai trò.
Adapter chưa nối vào DAG metadata-only; không thêm job giả hoặc transform mẫu.
Vì thế P1-08 ở phạm vi hiện tại chưa bao gồm job reconciliation/auto-retry Spark.

Chưa có verifier cho manifest nghiệp vụ; lớp nối truyền `verify_manifest=None`.
Nếu gặp build SUCCEEDED hoặc execution thành công cũ, P1-07 sẽ chặn trả output
khi chưa có verifier. Khi thêm transform, cần nối job, verifier và completion
trước khi nghiệm thu reuse đầu-cuối. Không dùng callback `lambda: True` để bỏ gate.

## File triển khai

- `orchestration/dags/bronze_to_silver.py`: DAG và dependency.
- `orchestration/pipeline.py`: adapter Bronze, chuẩn bị input và gọi P1-07.
- `orchestration/requests.py`: lưu JSON theo cơ chế create-only.
- `orchestration/spark_adapter.py`: giao diện DockerOperator cho job sau này.
- `docker/airflow/Dockerfile`, requirements và lock: đóng gói package nghiệp vụ.
- `docker/minio/bootstrap.sh`, `compose.yaml`, `.env.example`: user và kết nối.
- `pyproject.toml`: đóng gói package orchestration.

Không thay logic `silver/builds.py`, `silver/lookup.py` hoặc schema SQL ở P1-08.
Không sửa roadmap theo yêu cầu giữ nguyên tài liệu đó.

## Dependency lock

Đã resolve lại lock Airflow để thêm dependencies Bronze. Constraints gốc ghim
PyArrow 18, trong khi dự án yêu cầu >=22. Script compile chỉ loại constraint
PyArrow rồi dùng pin 22.0.0 trong requirements.in; giữ các constraint khác.
Đây là thay đổi dependency cần bạn kiểm chứng bằng build/runtime, không phải
bằng chứng image đã chạy thành công.

Lệnh tái tạo lock:

```bash
sh docker/airflow/compile-lock.sh
```
