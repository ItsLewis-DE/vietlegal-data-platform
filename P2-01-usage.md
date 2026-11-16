# P2-01 — Profiling nguồn bằng Spark

Luồng mới: Bronze VERIFIED → prepare_silver → source_profile → check_profile.
Không tạo file test, không chạy test, job Spark, build image hay trigger DAG trong
lượt triển khai. Chỉ resolve lock dependency Spark để bạn build và chạy sau.

## Cách chạy

Rebuild cả hai image để code được hash ở Airflow giống code chạy trong Spark:

```bash
docker compose build airflow-scheduler spark-client
docker compose up -d airflow-api airflow-scheduler airflow-dag-processor
```

Sau đó trigger DAG `bronze_to_silver` từ UI. Configuration ví dụ:

```json
{"max_concurrent_configs": 2, "max_attempts": 3}
```

`max_concurrent_configs` nhận 1–3, mặc định 2. Một task/container/SparkContext,
không phải ba container. PySpark InheritableThread giữ thread-local cho job
group/pool; FAIR chia sẻ tài nguyên giữa các config. Giới hạn local[2], driver
1 GiB/container 2 GiB giữ nguyên; giảm mức song song nếu máy thiếu tài nguyên.

Không dùng lại DAG run metadata-only cũ sau khi đổi code/config. Request profile
có namespace riêng `silver/profile/attempt-NNN.json` và build ID theo code/config
profiling mới; không chỉnh lại lịch sử build P1-08 đang có.

## Đầu vào và thống kê

Request cố định danh sách object từ plan/report Bronze, các ID, fingerprint,
code hash, config, phiên bản Spark/image và prefix output. Driver xác nhận UUID,
đường dẫn, code của image và phiên bản Spark trước khi chạy. Không rehash Parquet
hoặc chạy lại gate tải Bronze.

- Đọc từng object được khai báo, không LIST prefix để chọn input.
- Schema từng file được đối chiếu trước khi union. Cột bắt buộc không phải
  string hoặc bị thiếu chặn job; cột thêm được báo cáo.
- Một aggregate sử dụng giá trị tất cả cột, gồm nội dung HTML; tắt aggregate
  pushdown, ignoreCorruptFiles và ignoreMissingFiles. Không dùng count() riêng
  làm bằng chứng full scan. String còn được kiểm tra tính hợp lệ UTF-8.
- Null, chuỗi rỗng và chuỗi toàn whitespace được đếm riêng, không sửa dữ liệu.
- Thống kê độ dài ký tự/byte: min/max/tổng/trung bình và phân vị xấp xỉ p50/p90/p99,
  accuracy 10000 được ghi vào report.
- Khóa metadata/content là id; relationships là bộ ba doc_id/other_doc_id/relationship.
  Dòng thiếu khóa được đếm riêng, không đưa vào nhóm duplicate. Báo cáo số nhóm,
  số dòng trong nhóm và số dòng dư. Không xóa hoặc chọn bản ghi thắng.
- Count thực tế đối chiếu source_reported_num_rows, lệch thì chặn. Nếu không có
  count nguồn, ghi cảnh báo SOURCE_COUNT_UNAVAILABLE, không suy ra số kỳ vọng.
- Không collect HTML hoặc toàn bộ duplicate groups về driver. Không cache toàn
  bộ HTML; bước khóa có thể đọc lại cột khóa và shuffle.

## Báo cáo

```text
s3://ops/silver-profile/<silver_build_id>/<execution_id>/
    metadata.json
    content.json
    relationships.json
    summary.json
```

Bucket ops lấy từ cấu hình. Từng report có input refs/hash đã ghi nhận, schema,
count, chỉ số cột/khóa, warnings, blocking_errors và thời gian. Hash input là
provenance từ Bronze, không phải phép tính lại hash file trong job này.

Nếu một config lỗi, ghi report lỗi khi storage còn truy cập được; dừng nhận
config tiếp theo, hủy job group khác, join các thread trước khi kết thúc. Report
đã ghi được giữ nguyên. Không xuất summary thành công nếu thiếu bất kỳ config nào.

`check_profile` xác nhận container đúng execution đã dừng, exit code 0, summary
đúng input/build/execution/request hash, đủ ba report, hash report khớp, input
membership khớp và kết quả không có lỗi chặn. Chỉ đọc JSON, không scan lại Parquet.

Task check dùng all_done để còn ghi nhận lỗi khi Spark task thất bại, nhưng nó
raise lỗi nếu exit code hoặc artifact không hợp lệ. Không biến lỗi thật thành
DAG success. Nếu Docker task mất phản hồi nhưng container thực tế thành công và
report hợp lệ, check có thể xác nhận kết quả đó thay vì launch job thứ hai.

## Trạng thái, gửi lại và retry

- Container có tên theo execution ID và không tự xóa. Gửi lại task sẽ attach/
  wait container đang chạy hoặc đọc exit code container đã dừng; không tạo một
  job mới cho cùng execution. Container khác labels bị từ chối.
- Spark task retry chỉ phục hồi liên lạc/theo dõi cùng job. Container đã thất bại
  không được restart bằng execution cũ.
- Khi container đã xác nhận dừng mà gate lỗi, check ghi gate-failure.json và gọi
  catalog.fail(). Nếu Docker không truy cập được hoặc container còn sống, không
  tự đánh dấu FAILED/takeover.
- Để retry transform thật sau FAILED, clear từ prepare_silver và các task sau
  trong cùng DAG run, hoặc trigger DAG mới. Prepare dùng execution UUID mới,
  tuân ngân sách catalog, chạy lại cả ba config ở prefix mới. Không trộn report
  của hai execution. Không tự động triển khai replay từng config ở P2-01.
- Profile đạt: output XCom có SOURCE_PROFILE_COMPLETE cùng summary_ref/hash.
  Build/execution Silver vẫn RUNNING để tiếp tục P2-02+. Không gọi succeed(),
  chưa xuất bản Silver manifest nghiệp vụ, chưa nạp dữ liệu chatbot.
- Trigger DAG mới khi build đang RUNNING vẫn bị catalog chặn. Muốn tiếp tục dùng
  execution đó, dùng lại DAG run/request đang có; không xóa/reset build để né khóa.

Các request cũ sau khi đổi code/config bị từ chối. Giữ image cố định theo lượt
DAG; triển khai cùng bản code vào cả hai image. Runtime chưa được kiểm chứng trong
lượt này theo yêu cầu của bạn.

## File chính

- silver/jobs/profile.py: thống kê và điều phối config song song.
- silver/profile_report.py: IO request/report và gate xác minh summary dùng chung.
- orchestration/jobs/profile.py: entry point spark-submit.
- orchestration/pipeline.py: tạo request profiling và ghi nhận kết quả/lỗi.
- orchestration/spark_adapter.py: DockerOperator có reconcile container.
- orchestration/dags/bronze_to_silver.py: nối task source_profile/check_profile.
- Dockerfile/requirements Spark và spark-defaults.conf: đóng gói và runtime.

Không thêm bảng SQL, không đổi logic catalog P1-07. Chuẩn hóa/join/lineage từng
hàng/quarantine/replay/parser vẫn thuộc những bước tiếp theo.
