# RAG Office

Hiện đã triển khai **Bronze bước 1: chốt nguồn và commit** và **bước 2: lập kế
hoạch tệp** theo [thiết kế Bronze](docs/bronze-ingestion-flow.md). Các bước tải
Parquet, xác minh checksum thực nhận, manifest COMPLETE và bàn giao Silver chưa triển khai.

## Cài đặt

Yêu cầu Linux, Python 3.11 trở lên. Chạy từ thư mục gốc dự án:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e .
```

## MinIO bằng Docker

Yêu cầu Docker Engine và Docker Compose v2. Chuẩn bị cấu hình lần đầu:

```bash
cp .env.example .env
# Sửa MINIO_ROOT_PASSWORD trong .env (ít nhất 8 ký tự).
docker compose up -d
```

Compose khởi chạy MinIO, chờ healthcheck thành công rồi tạo bucket `rag-office`
(đổi qua `MINIO_BUCKET`). Service `minio-init` kết thúc với mã 0 khi tạo xong;
chạy lại không xóa hoặc ghi đè bucket đã có. `.env` được bỏ qua bởi Git.

| Mục | Giá trị mặc định |
|---|---|
| Console | http://localhost:9001 |
| S3 API từ máy host | http://localhost:9000 |
| S3 API từ service cùng Compose | http://minio:9000 |
| Tài khoản / access key | `MINIO_ROOT_USER` trong `.env` |
| Mật khẩu / secret key | `MINIO_ROOT_PASSWORD` trong `.env` |
| Bucket | `rag-office` |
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

MinIO đã sẵn sàng cho lưu trữ S3; các lệnh Bronze hiện vẫn ghi vào filesystem
`var/bronze/runs` như mô tả bên dưới.

## Chạy bước 1

```bash
.venv/bin/bronze-source --config configs/bronze-source.yaml --run-id bronze-001
```

Cấu hình mặc định ghim commit trong tài liệu. Có thể đổi `source_revision` trong
YAML thành `main` hoặc tên tag/nhánh rồi dùng **run ID mới** để chốt phiên bản đó.
Nếu bỏ `--run-id`, chương trình tạo ID mới và in ID trong JSON kết quả.

Lần đầu, chương trình gọi `HfApi.dataset_info` để xác minh revision tồn tại và
lấy commit đầy đủ. Chỉ yêu cầu trường `sha`, không liệt kê tệp hoặc tải dataset.
API tham khảo: [Hugging Face HfApi](https://huggingface.co/docs/huggingface_hub/package_reference/hf_api#huggingface_hub.HfApi.dataset_info).
Thư viện dùng cấu hình xác thực Hugging Face sẵn có nếu cần; hồ sơ run không lưu token.

Kết quả được in ra stdout và ghi tại:

```text
var/bronze/runs/bronze-001/source-lock.json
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

Hồ sơ được ghi qua tệp tạm rồi thay tên nguyên tử. Khóa `flock` theo run ngăn hai
worker trên cùng filesystem cùng chốt các commit khác nhau. Nếu lỗi trước khi hồ
sơ được công bố thì bước 1 chưa hoàn tất; chạy lại có thể resolve nguồn lại.
`--runs-dir` cho phép chọn thư mục khác; không dùng cơ chế này như khóa object storage.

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
var/bronze/runs/bronze-001/ingestion-plan.json
```

Kế hoạch chứa các đường dẫn nguồn, dung lượng/hash **dự kiến**, schema và số dòng
**nguồn công bố**, tổng số byte dữ liệu dự kiến, policy tải và thời điểm truy vấn
`planned_at` theo UTC. Metadata dùng để lập kế hoạch được giữ trong
`source_metadata` ngay trong JSON; không cần thêm file bằng chứng riêng ở bước này.
`source_lock_sha256` liên kết kế hoạch với đúng nội dung hồ sơ nguồn đã đọc.
`storage_path` tương đối so với thư mục chứa kế hoạch, ví dụ
`metadata/metadata.parquet`; đây mới là nơi dự định lưu, chưa tạo file dữ liệu.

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
hỏng hoặc policy khác sẽ bị từ chối. Khóa `.plan.lock` phối hợp các tiến trình
lập kế hoạch trên cùng filesystem Linux; kế hoạch được công bố bằng ghi tệp tạm
rồi thay tên nguyên tử. Bước 2 không sửa `source-lock.json` và không chạy bước 1
thay người dùng khi hồ sơ nguồn còn thiếu.

## Kiểm tra

Kiểm thử riêng bước 2, chạy offline:

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_plan.py' -v
```

Chạy toàn bộ kiểm thử:

```bash
.venv/bin/python -m unittest discover -s tests -v
```

Bộ kiểm tra chạy offline, mô phỏng nguồn đổi commit, chạy lại, worker đồng thời,
lỗi mạng, hồ sơ hỏng và ghi hồ sơ bị gián đoạn.
