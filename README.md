# RAG Office

Hiện đã triển khai **Bronze bước 1: chốt nguồn và commit**, **bước 2: lập kế
hoạch tệp** và **bước 4: tải qua file tạm local, upload và xác minh object MinIO**
theo [thiết kế Bronze](docs/bronze-ingestion-flow.md). Đã tạo `file-checks.json`
khi đủ ba file đạt. P1-04 đã có SQL thuần và module ghi lịch sử build/execution
Silver; consumer đầu vào và kiểm tra nghiệp vụ/schema trong Silver chưa triển khai.

Hướng phát triển toàn dự án và lộ trình Bronze → Silver → Gold → RAG kết hợp
agent self-healing được trình bày trong [master plan](docs/master-plan.md).
Các công việc tiếp theo, phụ thuộc và tiêu chí nghiệm thu được chia thành 7 phase
trong [backlog triển khai](docs/implementation-roadmap.md).
Plan dùng **Airflow** điều phối một DAG `max_active_runs=1`, `catchup=False`,
**Spark/PySpark** xử lý batch; Silver nhận file checks và dùng lịch sử build
để tránh xử lý trùng snapshot/phiên bản/phạm vi. Nền runtime P1-01/P1-02 có
Airflow + DockerOperator và image Spark riêng. Cách chạy nằm trong
[hướng dẫn runtime local](docs/local-runtime.md); cách tạo bảng catalog và dùng
module P1-04 ở [lịch sử build Silver](docs/silver-build-history.md).

## Profiling Silver và DockerOperator

DAG `bronze_to_silver` nối Bronze với bước chuẩn bị execution và job profiling.
Một container Spark xử lý lần lượt `metadata → content → relationships`; task
`check_profile` kiểm tra exit code và các báo cáo JSON. Profile hoàn thành chưa
đánh dấu toàn bộ Silver build SUCCEEDED: build tiếp tục chờ các bước Silver sau.

Task `source_profile` dùng **DockerOperator mặc định**, không có class operator
riêng hoặc cơ chế attach lại container. Các tham số command, image, tên container
và environment được Airflow render trước khi chạy. Labels chỉ giữ stage cố định.

### Connection MinIO cho container Spark

Tạo Connection trong Airflow trước khi trigger DAG:

| Trường | Giá trị |
|---|---|
| Connection ID | `minio_silver` |
| Connection Type | `Generic` |
| Login | Access key của tài khoản Silver, tương ứng `MINIO_SILVER_USER` |
| Password | Secret key tương ứng `MINIO_SILVER_PASSWORD` |

Connection này không cần Amazon provider. Operator lấy login/password bằng
template `conn.minio_silver` để truyền thành `AWS_ACCESS_KEY_ID` và
`AWS_SECRET_ACCESS_KEY` trong container. Endpoint, region và bucket ops lấy từ
`MINIO_ENDPOINT`, `MINIO_REGION`, `MINIO_OPS_BUCKET` của môi trường Airflow.
Các task chuẩn bị/catalog vẫn dùng biến môi trường ứng dụng trong Compose;
Connection phải dùng đúng tài khoản Silver có quyền đọc Bronze và ghi ops.
Không đưa mật khẩu vào DAG hoặc request JSON. Người có quyền quản lý Docker
vẫn có thể xem environment của container.

### Chạy lại sau lỗi

- `source_profile` có `retries=0`, không kế thừa retry mặc định của DAG. Container
  được giữ bằng `auto_remove='never'` với tên `rag-silver-<execution_id>`.
- `check_profile` vẫn chạy với `all_done`. Nó xác nhận container đúng tên,
  command/request/image và stage, đã dừng, rồi kiểm tra exit code/summary/report.
- Nếu container dừng nhưng job hoặc báo cáo lỗi, check ghi bằng chứng và chuyển
  execution/build sang FAILED. Chạy lại từ `prepare_silver` cùng các task sau để
  lấy execution mới; container và prefix output của attempt cũ được giữ lại.
- Chỉ clear `source_profile` trong khi container cùng tên còn tồn tại sẽ gặp lỗi
  trùng tên; operator mặc định không attach hoặc restart container đó.
- Khi worker mất kết nối mà container còn chạy, code không tự đánh dấu FAILED
  và không chạy attempt mới. Chờ/xác định job cũ đã dừng, rồi chạy lại bước
  `check_profile` để ghi nhận kết quả. Nếu không xác định được trạng thái thì
  giữ nguyên execution để người vận hành điều tra.
- Nếu lỗi xảy ra trước khi tạo container, chẳng hạn thiếu Connection, sửa cấu
  hình rồi có thể chạy lại task Spark khi đã xác nhận chưa có container đó.

Sau khi cập nhật code, rebuild hai image Airflow/Spark và tạo DAG run mới vì
request đã lưu gắn với code/config của lần chạy trước:

```bash
docker compose build airflow-scheduler spark-client
docker compose up -d airflow-api airflow-scheduler airflow-dag-processor
```

Thay đổi chuyển sang DockerOperator mặc định chưa được build hoặc chạy thử;
người vận hành thực hiện kiểm chứng trên môi trường local.

## Cài đặt

Yêu cầu Linux, Python 3.11 trở lên. Chạy từ thư mục gốc dự án:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e .
```

## MinIO bằng Docker

Yêu cầu Docker Engine và Docker Compose v2. Chuẩn bị cấu hình lần đầu:

```bash
python3 scripts/setup-local-env.py
docker compose --profile tools build airflow-init spark-client
docker compose up -d
```

Compose khởi chạy MinIO, PostgreSQL và Airflow. `minio-init` tạo các bucket
`bronze/silver/gold/ops` và tài khoản ứng dụng; chạy lại giữ dữ liệu hiện có.
Các service init kết thúc mã 0 khi hoàn tất. `.env` được bỏ qua bởi Git; script
setup điền cấu hình còn thiếu và giữ giá trị đã có. Chi tiết database, quyền và
DAG smoke ở [hướng dẫn runtime local](docs/local-runtime.md).

| Mục | Giá trị mặc định |
|---|---|
| Console | http://localhost:9001 |
| S3 API từ máy host | http://localhost:9000 |
| S3 API từ service cùng Compose | http://minio:9000 |
| Tài khoản / access key | `MINIO_ROOT_USER` trong `.env` |
| Mật khẩu / secret key | `MINIO_ROOT_PASSWORD` trong `.env` |
| Bucket | `bronze` |
| Region cho S3 client | `us-east-1` |

Các cổng chỉ bind trên `127.0.0.1`. Có thể đổi cổng host bằng `MINIO_API_PORT`
và `MINIO_CONSOLE_PORT` trong `.env`. S3 client dùng HTTP và path-style addressing.

```bash
docker compose ps -a
docker compose logs --tail=50 minio minio-init
curl -f http://localhost:9000/minio/health/live
docker compose stop                 # Dừng; khởi chạy lại bằng docker compose up -d
docker compose down                 # Gỡ container/network, giữ dữ liệu
```

Dữ liệu nằm trong Docker volume `rag-office_minio-data`, tồn tại qua các lần
khởi động lại hoặc tạo lại container. `docker compose down -v` xóa cả volume.

MinIO Community hiện phân phối mã nguồn theo
[hướng dẫn upstream](https://github.com/minio/minio#source-only-distribution).
[Dockerfile](docker/minio/Dockerfile) build MinIO `RELEASE.2025-04-22T22-12-26Z`
và `mc` `RELEASE.2025-04-16T18-13-26Z`, kiểm tra SHA-256 của source archive.
Đây là cấu hình phát triển local ghim phiên bản cũ; lần build đầu cần mạng và
có thể mất vài phút. Nếu đã có image `rag-office-minio:2025-04` local thì Compose
tái sử dụng. Muốn build lại: `docker compose build minio`.

## Cấu hình lưu trữ Bronze

Hai bước Bronze đọc/ghi JSON trực tiếp trên MinIO. Chạy lệnh từ thư mục gốc dự án;
chương trình tự đọc `.env`, biến môi trường đã có được ưu tiên hơn giá trị trong
file. Không cần tải JSON về thành file local.

| Biến | Ý nghĩa / mặc định |
|---|---|
| `MINIO_ENDPOINT` | S3 endpoint; mặc định `http://localhost:<MINIO_API_PORT>` |
| `MINIO_API_PORT` | Cổng API từ host, mặc định `9000` |
| `MINIO_BUCKET` | Bucket đã tồn tại, mặc định `bronze` |
| `MINIO_RUNS_PREFIX` | Prefix chứa hồ sơ run, mặc định `runs` |
| `MINIO_REGION` | Region ký S3 request, mặc định `us-east-1` |
| `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | Tài khoản ứng dụng nếu có |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | Dùng tài khoản Compose nếu chưa cấu hình tài khoản ứng dụng |

Ví dụ cấu trúc object:

```text
s3://bronze/runs/bronze-001/source-lock.json
s3://bronze/runs/bronze-001/ingestion-plan.json
```

Giữ prefix ổn định theo `run_id` để bước 2 tìm được hồ sơ nguồn mà không cần biết
commit từ trước. Commit, repository và scope nằm trong hồ sơ và kế hoạch. Chưa
có cơ chế dedupe snapshot giữa các run khác nhau; phần đó thuộc công bố manifest.

Nếu đã có `.env` cũ, đặt `MINIO_BUCKET=bronze` rồi chạy
`docker compose run --rm minio-init` để tạo bucket tương ứng. Bucket/dữ liệu cũ
không bị xóa. Nếu dùng MinIO khác, tạo bucket bằng công cụ quản trị của hệ thống đó.

## Chạy bước 1

```bash
.venv/bin/bronze-source --config configs/bronze-source.yaml --run-id bronze-001
```

Cấu hình hiện tại chọn `main`; bước 1 resolve thành commit cụ thể cho run.
Có thể đổi `source_revision` trong YAML thành commit cố định hoặc tên tag/nhánh
rồi dùng **run ID mới** để chốt phiên bản đó.
Nếu bỏ `--run-id`, chương trình tạo ID mới và in ID trong JSON kết quả.

Lần đầu, chương trình gọi `HfApi.dataset_info` để xác minh revision tồn tại và
lấy commit đầy đủ. Chỉ yêu cầu trường `sha`, không liệt kê tệp hoặc tải dataset.
API tham khảo: [Hugging Face HfApi](https://huggingface.co/docs/huggingface_hub/package_reference/hf_api#huggingface_hub.HfApi.dataset_info).
Thư viện dùng cấu hình xác thực Hugging Face sẵn có nếu cần; hồ sơ run không lưu token.

Kết quả được in ra stdout và ghi tại:

```text
s3://bronze/runs/bronze-001/source-lock.json
```

Các trường chính:

| Trường | Ý nghĩa |
|---|---|
| `requested_revision` | Nhánh, tag hoặc commit người vận hành yêu cầu |
| `source_revision` | Commit đầy đủ đã xác minh; dùng cho mọi bước tiếp theo |
| `scope`, `configs` | Phạm vi được chọn; hiện chỉ hỗ trợ `current_v1` và đúng ba config |
| `resolved_at` | Thời điểm chốt nguồn theo UTC, không phải ngày thu thập hay ngày hiệu lực |
| `status` | `SOURCE_PINNED`: mới chốt nguồn, chưa nhận bộ dữ liệu |

Chạy lại cùng lệnh và `run_id` sẽ đọc nguyên hồ sơ đã lưu, không gọi lại nguồn,
không thay commit hoặc thời điểm chốt. Cấu hình phải khớp hồ sơ cũ; muốn đổi nguồn
hoặc revision, tạo run mới. Hồ sơ hỏng bị từ chối, không tự ghi đè.

Hồ sơ được serialize thành byte UTF-8 trong RAM rồi ghi bằng `PutObject` với
`If-None-Match: *`, chỉ tạo object khi key chưa tồn tại. Không dùng file tạm,
`flock` hoặc rename local. Nếu hai worker cùng bắt đầu, có thể có hai yêu cầu
Hugging Face nhưng chỉ một hồ sơ được công bố; cả hai đọc lại hồ sơ thắng để
dùng cùng commit. Nếu kết quả ghi không rõ do lỗi mạng, chạy lại cùng run ID sẽ
đọc hồ sơ đã công bố nếu có. Không có cơ chế fallback sang local.

Tên config được kiểm tra theo phạm vi nội bộ. Việc đối chiếu config với tệp thực
tế tại commit, lấy dung lượng và checksum thuộc bước lập kế hoạch tiếp theo.

## Chạy bước 2

Sau khi bước 1 tạo `source-lock.json`, dùng đúng run ID đó:

```bash
.venv/bin/bronze-plan --run-id bronze-001
```

Cài lại package bằng `pip install -e .` nếu môi trường đã được cài trước khi thêm
lệnh `bronze-plan`. Cũng có thể dùng `.venv/bin/python -m bronze.plan --run-id bronze-001`.

Bước 2 chỉ đọc hồ sơ nguồn, không đọc lại YAML hoặc resolve lại `main`. Nó gọi
`dataset_info(files_metadata=True)` theo commit đã chốt, xác nhận ba đường dẫn
Parquet bắt buộc và khai báo config/split trên dataset card, rồi lấy dung lượng
và SHA-256 LFS. Thiếu file, thiếu hash chuẩn, sai commit hoặc bố cục nguồn không
còn khớp `current_v1` sẽ chặn công bố kế hoạch.

Kế hoạch được in ra stdout và lưu tại:

```text
s3://bronze/runs/bronze-001/ingestion-plan.json
```

Kế hoạch chứa các đường dẫn nguồn, dung lượng/hash **dự kiến**, schema và số dòng
**nguồn công bố**, tổng số byte dữ liệu dự kiến, policy tải và thời điểm truy vấn
`planned_at` theo UTC. Metadata dùng để lập kế hoạch được giữ trong
`source_metadata` ngay trong JSON; không cần thêm file bằng chứng riêng ở bước này.
`source_lock_sha256` liên kết kế hoạch với đúng nội dung hồ sơ nguồn đã đọc.
Kế hoạch dùng `plan_version: 2`, có trường `storage` chứa backend, bucket và prefix.
`source_lock_ref` là URI S3 đầy đủ. `storage_path` là object key đầy đủ trong bucket,
ví dụ `runs/bronze-001/metadata/metadata.parquet`; đây mới là nơi dự định lưu,
chưa tạo file dữ liệu. `source-lock.json` vẫn dùng `record_version: 1`.

Policy mặc định là tải tối đa một file đồng thời, tối đa ba attempt cho mỗi file
(tính cả lần đầu). Có thể chỉ định khi lập kế hoạch lần đầu:

```bash
.venv/bin/bronze-plan --run-id bronze-001 --max-concurrent-files 2 --max-attempts-per-file 5
```

Policy được ghi để bước tải sử dụng về sau; bước 2 không thực hiện tải hay retry
Parquet. Tổng byte là dung lượng ba file nén, chưa tính hồ sơ, file tạm hay bản sao.
Schema/số dòng chưa được tự đo từ Parquet và chưa được coi là kết quả xác minh.

Chạy lại cùng run và policy sẽ kiểm tra rồi dùng nguyên kế hoạch cũ, không gọi
nguồn, không cập nhật thời điểm và không ghi đè. Hồ sơ nguồn thay đổi, kế hoạch
hỏng hoặc policy khác sẽ bị từ chối. Kế hoạch cũng được công bố bằng conditional
PUT rồi đọc lại để kiểm tra hồ sơ thực sự được lưu. Bước 2 không sửa
`source-lock.json` và không chạy bước 1 thay người dùng khi hồ sơ nguồn còn thiếu.

YAML vẫn là cấu hình đầu vào local. Tham số `--runs-dir` và đối số Python
`runs_dir` đã được bỏ; các hàm nhận `store` để truyền kết nối MinIO hoặc mock
trong kiểm thử. Các hồ sơ cũ trong `var/bronze/runs` không được tự di chuyển,
xóa hoặc dùng làm fallback. Hãy tạo run mới trên MinIO; kế hoạch local phiên bản
1 không tương thích trực tiếp với đường dẫn S3 của phiên bản 2.

## Chạy bước 4 — tải tệp vào MinIO

Run phải có `source-lock.json` và `ingestion-plan.json` phiên bản 2. Cài lại package
để nhận PyArrow và lệnh mới (nếu dùng uv: `uv pip install --python .venv/bin/python -e .`).

```bash
.venv/bin/bronze-download --run-id bronze-001
```

Cũng có thể chạy `.venv/bin/python -m bronze.download --run-id bronze-001`.
Chọn ổ đĩa chứa file tạm bằng `--temp-dir /duong/dan/da-ton-tai`; mặc định dùng
thư mục tạm của hệ thống. Cần đủ chỗ cho các file đang xử lý đồng thời, cộng
những bản tạm thất bại còn giữ lại.

Lệnh đọc kế hoạch từ MinIO, tải nguyên byte theo commit đã chốt vào file tạm,
so dung lượng/SHA-256 và đọc footer Parquet. Sau đó upload bằng conditional PUT
vào đúng `storage_path`, GET object đích để đo lại toàn bộ size/hash. Chỉ khi
object đích khớp bản local đã kiểm tra mới ghi `VERIFIED` và xóa thư mục tạm
của file đó. Kết quả footer ghi schema/số dòng quan sát được; không quét toàn bộ
hàng hoặc kiểm tra quy tắc nghiệp vụ ở bước này.

Ví dụ các object sau một lần tải thành công:

```text
s3://bronze/runs/bronze-001/
├── metadata/metadata.parquet
├── content/content.parquet
├── relationships/relationships.parquet
└── evidence/
    ├── attempts/
    │   ├── metadata-attempt-001.started.json
    │   ├── metadata-attempt-001.json
    │   ├── content-attempt-001.started.json
    │   ├── content-attempt-001.json
    │   ├── relationships-attempt-001.started.json
    │   └── relationships-attempt-001.json
    ├── checks/<execution_id>.json
    └── file-checks.json
```

- `*.started.json` được tạo trước khi xử lý, giữ lượt thử bằng conditional create.
  `*.json` tương ứng ghi kết quả `VERIFIED` hoặc `FAILED`, bước lỗi, mã lỗi,
  phép đo và thời điểm. File kết quả không ghi đè lịch sử lần trước.
- `checks/<execution_id>.json` tổng hợp kết quả mỗi lần gọi lệnh, cả thành công
  lẫn thất bại; URI nằm trong `report_ref` của JSON in ra stdout.
- `file-checks.json` chỉ được tạo khi đủ ba file đạt; giữ kết quả lần thành công
  đầu tiên. Theo plan mới, đây là đầu vào consumer Silver dự kiến sau khi kiểm
  tra khớp plan/source lock. Nó ghi bằng chứng byte/footer, chưa quét mọi hàng.
  Các lần gọi download sau vẫn đo lại object, không chỉ tin JSON cũ; run cũ cần
  kết quả xác minh mới trước khi dùng cho Silver. Consumer chưa được triển khai.

Nếu tải/upload lỗi, retry theo `download_policy` với backoff/jitter. Ngân sách
attempt tính trên cùng run và giữ qua các lần gọi lệnh; một lượt đã bắt đầu vẫn
được tính nếu worker chết trước khi ghi kết quả. Không tự tăng ngân sách hoặc
thay policy trong kế hoạch. Khi hết lượt và chưa có object hợp lệ, dùng run mới.
Các request retry nội bộ của SDK vẫn có thể xảy ra trong một attempt.

Chạy lại cùng lệnh sẽ GET và kiểm tra object đã có trước khi tải nguồn. Upload
mất phản hồi nhưng object đã được ghi cũng được đối soát theo cách này. Nếu key
đã có nhưng sai size/hash thì báo lỗi, giữ bằng chứng và không ghi đè; dùng run
mới để nhận bản thay thế. Một lượt chỉ có `started.json` mà thiếu kết quả biểu
thị lượt đang chạy hoặc đã bị gián đoạn; không tự nhận lại lượt đó. Các worker
đồng thời dùng chung ngân sách và conditional PUT để tránh ghi đè.

Bản local hợp lệ được dùng lại khi retry upload trong cùng lần gọi lệnh. Bản
tải dở từ nguồn được tải lại từ đầu; phiên bản này chưa resume HTTP Range hoặc
dò lại file tạm của lần gọi trước. Nếu file thất bại, thư mục tạm được giữ và
đường dẫn nằm trong `local_path` của báo cáo để kiểm tra/dọn thủ công. Nếu byte
khớp nguồn nhưng Parquet không đọc được, lưu thêm payload trong
`evidence/failed/<attempt_id>/payload` để giữ bằng chứng trên MinIO.

Mã thoát là `0` khi cả ba file `VERIFIED`, `1` khi có lỗi. Lỗi không chứa exception
text hoặc URL ký tạm trong báo cáo. Nếu MinIO không ghi được bằng chứng hoặc
nguồn/kế hoạch thay đổi giữa chừng, lệnh dừng với lỗi; không coi dữ liệu là đã
công bố cho Silver. Bước 4 chưa tải README riêng hoặc gọi Silver. Plan mới
không yêu cầu manifest/handoff Bronze riêng; DAG và lịch sử build còn cần
triển khai. Upload hiện dùng PUT đơn cho file tối đa 5 GiB, chưa dùng multipart.

## Kiểm tra

Kiểm thử riêng bước 2, chạy offline:

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_plan.py' -v
```

Chạy toàn bộ kiểm thử offline (các bài tích hợp MinIO được bỏ qua):

```bash
.venv/bin/python -m unittest discover -s tests -v
```

Chạy thêm kiểm thử với MinIO thật, bucket được tạo sẵn:

```bash
BRONZE_TEST_MINIO=1 .venv/bin/python -m unittest discover -s tests -v
```

Các bài tích hợp tạo object trong prefix `tests/<uuid>/runs/` rồi dọn chính các
object đó. Bài tải dùng HTTP server local, redirect thật và MinIO thật với Parquet
mẫu nhỏ; không tải bộ dataset nguồn. Các bài offline mô phỏng S3/Hugging Face,
kiểm tra chạy lại, giới hạn retry, mất phản hồi PUT, checksum sai, Parquet lỗi,
cấu hình sai và từ chối ghi đè. Lần chạy CLI bước 1–2 với nguồn thật được ghi riêng trong
[báo cáo chuyển MinIO](docs/minio-migration-report.md).
