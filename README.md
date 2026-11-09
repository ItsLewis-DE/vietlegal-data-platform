# RAG Office

Hiện đã triển khai **Bronze bước 1: chốt nguồn và commit** theo
[thiết kế Bronze](docs/bronze-ingestion-flow.md). Các bước lập kế hoạch tệp,
tải Parquet, xác minh checksum, manifest COMPLETE và bàn giao Silver chưa triển khai.

## Cài đặt

Yêu cầu Linux, Python 3.11 trở lên. Chạy từ thư mục gốc dự án:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e .
```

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

## Kiểm tra

```bash
.venv/bin/python -m unittest discover -s tests -v
```

Bộ kiểm tra chạy offline, mô phỏng nguồn đổi commit, chạy lại, worker đồng thời,
lỗi mạng, hồ sơ hỏng và ghi hồ sơ bị gián đoạn.
