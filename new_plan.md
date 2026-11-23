# Kế hoạch triển khai retry độc lập cho Silver profile

Ngày lập: **19/11/2026**. Điểm xuất phát: commit `6352adf` (`profile_file`). Kế hoạch này chi tiết hóa P2-01 và phần phục hồi Spark cần cho profile trong P5-05 của [roadmap hiện tại](docs/implementation-roadmap.md), theo [quy tắc retry và replay trong master plan](docs/master-plan.md#82-retry-và-replay).

Mốc cuối là `source_profile` có thể retry độc lập trong cùng DAG run, giữ nguyên Bronze run và Silver build execution. Profile thành công để lại checkpoint bền vững cho bước sau. Transform, xuất bản Silver, projection, Gold và replay theo shard thuộc các mốc sau.

## 1. Điểm xuất phát và luồng đích

- Bronze đã có `prepare → pin_source → plan_ingestion → download_ingestion`, lưu kết quả xác minh và tham chiếu đầu vào trên MinIO.
- `catalog_decision()` hiện tạo request profile theo `attempt-NNN.json` và dùng cùng `execution_id` cho container Spark lẫn dòng trong `catalog.transform_runs`.
- DAG hiện nối `prepare_silver → source_profile → check_profile`. DockerOperator có `retries=0`. `check_profile` có thể đánh dấu cả build `FAILED` khi container lỗi. DAG chưa có đường tự chọn attempt profile khác sau lỗi này.
- Spark đã profile lần lượt `metadata`, `content`, `relationships` và lưu report theo lần chạy. Có thể giữ phần tính toán profile hiện tại.

```text
Bronze VERIFIED → prepare_silver → source_profile → checkpoint profile trên MinIO
                                       ↻ retry riêng
```

`prepare_silver` chỉ chọn và ghi nhận Silver build execution. `source_profile` tự lấy hoặc tạo attempt profile, chạy hoặc theo dõi container, rồi ghi nhận kết quả. Airflow retry riêng task này. Task đọc lại request đã chốt và tìm attempt hiện tại trước khi quyết định tiếp tục.

| Khái niệm | Nơi lưu | Vòng đời |
|---|---|---|
| `silver_build_id` | `catalog.silver_builds` | Build theo snapshot và phiên bản xử lý. Giữ nguyên khi profile thử lại. |
| `execution_id` | `catalog.transform_runs` | Lần thực hiện build. `prepare_silver` tạo hoặc nhận lại ID đã lưu. Giữ nguyên qua mọi lần thử profile trong execution đó. |
| `stage_attempt_id` | `catalog.stage_attempts` | Một lần thử của stage `PROFILE`. Attempt mới có UUID, container và thư mục report riêng. |
| `profile_completion_ref` | Bucket `ops`, URI trả qua XCom | Checkpoint của attempt profile đã hoàn thành, gắn với build, execution, đầu vào và cấu hình đã chốt. |

Ví dụ, với build `B1` và execution `E1`, attempt `P1` lỗi tạm thời. Lần retry dùng `P2` nếu `P1` đã dừng, được ghi `FAILED` và còn lượt. Nếu task chỉ mất kết nối trong khi `P1` đang chạy, lần retry tiếp tục theo dõi `P1`. Khi `P2` thành công, task trả checkpoint của `P2`, còn build và `E1` tiếp tục `RUNNING` để chờ các bước Silver sau này.

## 2. Thứ tự triển khai

| Phase | Kết quả cần đạt | Phụ thuộc |
|---|---|---|
| 1 — Tách execution và attempt | Catalog lưu lịch sử profile riêng, `prepare_silver` trả execution ổn định | PostgreSQL catalog và Bronze đã xác minh |
| 2 — Chạy và khôi phục profile | `source_profile` retry độc lập, đối soát container và lưu checkpoint | Phase 1 |
| 3 — Nghiệm thu và chuyển sang luồng mới | Có kiểm thử lỗi/gián đoạn, hướng dẫn vận hành và quy tắc chuyển từ run cũ | Phase 2 |

## 3. Phase 1 — Tách execution của build và attempt profile

**Mục tiêu.** Một lần retry task profile thay đổi lịch sử `PROFILE` mà không cần tạo execution build khác hay chạy lại Bronze.

| Mã | Công việc | Đầu ra và tiêu chí hoàn tất | Phụ thuộc |
|---|---|---|---|
| P1-01 | Thêm `catalog.stage_attempts` vào script SQL hiện có | Tạo bảng sau `catalog.transform_runs`. Lưu UUID attempt, FK `execution_id`, `stage`, `attempt_no`, trạng thái, thời gian, request ref/hash, output prefix, checkpoint ref/hash hoặc lỗi và cờ retry. Có unique `(execution_id, stage, attempt_no)` và tối đa một attempt `RUNNING` cho cùng execution/stage. Script dùng cho catalog tạo mới. | Schema `catalog` và role `rag_silver` |
| P1-02 | Thêm thao tác catalog cho stage attempt | Cấp số lượt và ghi attempt trong transaction, với giả định chỉ một worker ghi catalog tại một thời điểm. Trả lại attempt đang chạy hoặc đã thành công khi nhận lại cùng công việc. Chỉ cấp lượt tiếp theo sau `FAILED` có thể retry và còn ngân sách. Cập nhật kết quả chỉ cho đúng attempt, gọi lại với cùng kết quả cho ra trạng thái nhất quán. | P1-01 |
| P1-03 | Tách chuẩn bị build khỏi chuẩn bị profile | `prepare_silver` tiếp tục dùng `lookup_build()` để đối soát Bronze và lưu request cấp build với `execution_id` ổn định. Bỏ việc chọn lượt profile khỏi `catalog_decision()`. Pointer trả về chỉ gồm ID và tham chiếu. Request đóng băng ref/hash đầu vào và code/config áp dụng cho lần chạy. | P1-02 |
| P1-04 | Chốt ngân sách profile | Đề xuất `profile_max_attempts=3` mặc định, tính cả lần đầu, lưu theo cấu hình của DAG run. Catalog stage quyết định số lượt đã cấp, qua mọi lần Airflow retry hoặc clear task. Giới hạn retry và deadline Airflow kiểm soát số lần gọi task và thời gian chờ. Mất phản hồi rồi tiếp tục cùng UUID không cấp thêm lượt Spark. | P1-02 |

**Gate kết thúc.** Hai lần chuẩn bị cùng một DAG run trả cùng `execution_id`. Profile `P1` thất bại và `P2` được cấp dưới cùng execution. Gửi lại request nhận đúng attempt đã cấp. Ràng buộc PostgreSQL chặn dữ liệu attempt trùng. Hai bảng build/execution giữ nguyên lịch sử.

**Vị trí.** `sql/create_silver_build_history.sql` tạo cả ba bảng. P1-02 dự kiến thêm `silver/stage_attempts.py`. Tái sử dụng `silver/builds.py`, `silver/lookup.py` và `orchestration/requests.py` cho cấp build và lưu request.

## 4. Phase 2 — Chạy profile và phục hồi khi retry

**Mục tiêu.** Sau lỗi, chỉ chạy lại `source_profile`. Task có thể theo dõi job còn sống, ghi nhận job đã dừng hoặc mở attempt mới theo trạng thái trong catalog.

| Mã | Công việc | Đầu ra và tiêu chí hoàn tất | Phụ thuộc |
|---|---|---|---|
| P2-01 | Chốt request của từng attempt | Lưu bằng cơ chế create-only trên MinIO. Request có build ID, execution ID cha, attempt ID, đầu vào và code/config hash. Nếu PostgreSQL đã cấp attempt nhưng chưa lưu được request, lần gọi sau tạo lại đúng request của UUID đó từ đầu vào đã chốt. Request hoặc hash khác với hồ sơ đã ghi bị từ chối. | P1-02–P1-04 |
| P2-02 | Tìm lại hoặc khởi chạy container Spark | Đặt tên theo `stage_attempt_id`. Tạo container, lưu Docker ID và dấu nhận diện trước khi start. Sau mất phản hồi khi tạo, tìm lại theo tên và đối chiếu command, image, label và request trước khi lưu Docker ID. Khi đã lưu ID, dùng ID đó để theo dõi. Ghi exit code đã quan sát cho đúng container vào MinIO trước khi cập nhật DB. | P2-01 |
| P2-03 | Ghi lỗi và phân loại retry | Sau khi xác nhận container đã dừng, lưu bằng chứng và đánh dấu attempt `FAILED`. Dùng mã lỗi có cấu trúc từ job hoặc Docker để phân biệt lỗi tạm thời với lỗi cố định như thiếu cột bắt buộc. Mã chưa phân loại thì dừng để kiểm tra. Gián đoạn Docker, MinIO hoặc PostgreSQL khi chưa rõ kết quả giữ nguyên attempt để đối soát. | P2-02 |
| P2-04 | Ghi checkpoint profile | Container đúng request thoát thành công thì ghi `completion.json` với build ID, execution ID, stage attempt ID, fingerprint đầu vào, code/config hash và request hash. Lưu checkpoint ref/hash vào catalog stage và trả `profile_completion_ref` qua XCom. Lần retry tiếp tục ghi catalog nếu đã có kết quả container hoặc checkpoint. Khi stage đã thành công, trả lại checkpoint đã lưu. | P2-02 |
| P2-05 | Nối DAG với task profile độc lập | DAG dừng ở `prepare_silver → source_profile`. Gộp xử lý container và cập nhật kết quả vào `source_profile`, thay luồng DockerOperator rồi `check_profile` hiện tại. Airflow retry toàn task sau lỗi tạm thời. Dừng retry tự động nếu lỗi cố định hoặc hết lượt. Chỉ gọi `BuildCatalog.fail()` khi xác nhận execution phải kết thúc, chẳng hạn đã hết lượt sau một lần profile thất bại. | P2-01–P2-04 |

Report profile và `summary.json` vẫn được Spark ghi theo attempt để xem kết quả. Quyết định hoàn tất dựa trên kết quả container của đúng attempt đã được ghi nhận và checkpoint tương ứng. Bước điều phối bỏ qua đọc lại hoặc xác minh nội dung `summary.json`. Khi chỉnh job, bỏ đường tắt coi sự tồn tại của `summary.json` là đủ để trả thành công. Việc tìm lại kết quả đã ghi thuộc task điều phối.

| Trạng thái lúc task được chạy lại | Cách xử lý |
|---|---|
| Đã cấp UUID, chưa tạo container | Hoàn tất request và tạo container bằng cùng UUID. |
| Container đã tạo hoặc đang chạy | Tìm lại, kiểm tra danh tính và tiếp tục đúng container. Chỉ start container ở trạng thái `created`. |
| Đã lưu Docker ID nhưng chưa xác định container đã dừng | Giữ attempt hiện tại. Nếu container mất hoặc danh tính sai, báo cần đối soát. |
| Đã có kết quả dừng, DB chưa ghi nhận | Dùng kết quả đã lưu để hoàn tất ghi nhận cùng attempt. |
| Đã xác nhận `FAILED`, lỗi cho phép retry, còn lượt | Cấp UUID tiếp theo trong cùng execution, dùng thư mục report mới. |
| Profile đã `SUCCEEDED` | Trả checkpoint của attempt thành công. |
| Hết lượt sau lỗi đã xác nhận hoặc gặp lỗi cố định | Ghi lỗi kết thúc cho execution và build. Clear task không reset ngân sách. |

Nếu Airflow hết lượt trong lúc trạng thái container còn chưa xác định, catalog giữ attempt `RUNNING`. Người vận hành có thể kiểm tra Docker rồi chạy lại riêng `source_profile` để đối soát cùng attempt. Sau khi catalog đã ghi build execution kết thúc, mở execution khác là thao tác recovery ngoài phạm vi kế hoạch này.

**Gate kết thúc.** `P1` gặp lỗi tạm thời và dừng, `source_profile` tự retry với `P2`, checkpoint trỏ đúng `P2`. `prepare_silver` và các task Bronze vẫn giữ kết quả cũ. Nếu `P1` còn chạy, lần retry chỉ theo dõi `P1`. Sau khi profile hoàn thành, build ở `RUNNING` và trạng thái `PROFILE` là `SUCCEEDED`.

**Vị trí đề xuất.** `orchestration/dags/bronze_to_silver.py`, `orchestration/pipeline.py`, `orchestration/spark_adapter.py`, `orchestration/jobs/source_profile.py`, `silver/profile_report.py`.

## 5. Phase 3 — Nghiệm thu và chuyển sang luồng mới

**Mục tiêu.** Chạy được các ca lỗi chính trong môi trường kiểm thử và giữ nguyên lịch sử đã ghi bởi luồng cũ.

| Mã | Công việc | Đầu ra và tiêu chí hoàn tất | Phụ thuộc |
|---|---|---|---|
| P3-01 | Kiểm thử catalog và phục hồi sau gián đoạn | Kiểm tra ràng buộc chống trùng, cấp attempt/mất phản hồi, mất phản hồi khi tạo hoặc start container, job còn chạy, đã ghi kết quả container nhưng DB chưa commit và đã ghi checkpoint nhưng Airflow chưa nhận. Các ca phục hồi dùng đúng UUID và giữ nguyên bằng chứng. | Phase 2 |
| P3-02 | Chạy DAG tích hợp trên fixture | Dùng Airflow, Spark, MinIO và PostgreSQL kiểm thử. Tạo một lỗi tạm thời ở `P1` rồi cho `P2` thành công. Xác nhận **chỉ task `source_profile` chạy lại**, build execution ID giữ nguyên, hai attempt ghi hai thư mục riêng và checkpoint trỏ đúng attempt đã thành công. Chạy thêm ca lỗi dữ liệu cố định và ca hết ngân sách. | P3-01 |
| P3-03 | Áp dụng SQL và viết hướng dẫn vận hành | Dùng script trên catalog trống. Nếu chọn tạo lại catalog local, dừng hoặc đối soát các job cũ và sao lưu lịch sử cần giữ trước khi xóa bảng. Request và report cũ trên MinIO vẫn là hồ sơ của luồng cũ. Dùng run mới cho kiểu hồ sơ mới. Ghi hướng dẫn tra `execution_id`, `stage_attempt_id`, Docker ID, report lỗi và checkpoint, cùng cách clear riêng `source_profile` khi cần đối soát. | P3-02 |

**Gate cuối.** Một Silver build execution trải qua được `PROFILE P1 FAILED → PROFILE P2 SUCCEEDED` trong cùng DAG run. Retry và phục hồi sau mất phản hồi giữ nguyên dữ liệu Bronze, không tạo container trùng, không ghi đè report cũ và không đánh dấu toàn bộ build `SUCCEEDED`. Checkpoint có URI và fingerprint rõ ràng để task Silver sau này có thể nhận đúng kết quả profile.
