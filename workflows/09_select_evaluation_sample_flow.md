# Workflow P2-08 · Select Evaluation Sample

## 1. Overview

- **Purpose** · Chọn một bộ văn bản tiếng Việt để gán nhãn và đánh giá parser HTML, sau đó dùng các câu hỏi có bằng chứng để đánh giá truy xuất RAG. Bộ mẫu gồm cả ca thông thường, ca HTML khó và ca thiếu hoặc xung đột nội dung.
- **Trigger** · Chạy lệnh từ terminal sau khi có checkpoint thành công của `reconcile_documents`.
- **Entry Point** · `python -m scripts.select_evaluation_sample` gọi `main()`. Lệnh dùng Python và PyArrow để đọc Parquet từ MinIO. [CLI](../scripts/select_evaluation_sample.py#L163)
- **Input** · URI và SHA-256 của `completion.json` P2-04, bộ Parquet `outputs.documents`, và cấu hình [evaluation-sample.yaml](../configs/evaluation-sample.yaml). Report `content.json` từ P2-01 là đầu vào tùy chọn.
- **Output** · Bốn file local dưới `evaluation/`. CLI ghi manifest và báo cáo chọn mẫu, đồng thời khởi tạo hai file JSONL dành cho bước gán nhãn. [Ghi đầu ra](../scripts/select_evaluation_sample.py#L125)

## 2. Execution Flow

```mermaid
flowchart TD
    A["P2-04 trả URI và SHA-256 của completion.json"] --> B["Chạy CLI và đọc cấu hình chọn mẫu"]
    B --> C["Xác minh checkpoint, build request và Bronze plan"]
    C --> D{"Có kèm URI và SHA-256 report P2-01?"}
    D -->|Có| J["Đọc thống kê HTML từ content.json"]
    D -->|Không| E["Đọc Parquet theo outputs.documents, kiểm tra byte, hash và cột"]
    J --> E
    E --> F["Đọc theo lô và nhận diện dấu hiệu của từng văn bản"]
    F --> K["Đối chiếu tổng số dòng với checkpoint"]
    K --> G["Chọn theo nhóm ưu tiên, rồi lấp số suất còn lại"]
    G --> H["Chia dev và holdout theo nhóm văn bản"]
    H --> I["Ghi manifest, selection report và khởi tạo hai file nhãn"]
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `main()` · `read_settings()` · `_stores()` | [CLI](../scripts/select_evaluation_sample.py#L163) · [Cấu hình](../evaluation/sampling.py#L130) · [MinIO](../scripts/select_evaluation_sample.py#L146) | Kiểm tra tham số và cấu hình, tạo kết nối đến các bucket Ops, Silver và Bronze. |
| 02 | `load_source()` | [select_evaluation_sample.py](../scripts/select_evaluation_sample.py#L41) | Xác minh checkpoint P2-04, đối chiếu build request và Bronze plan để xác định snapshot, commit nguồn và đúng bộ `documents`. |
| 03 | `_candidates()` · `inspect_document()` | [Đọc Parquet](../scripts/select_evaluation_sample.py#L75) · [Nhận diện dấu hiệu](../evaluation/sampling.py#L93) | Tải từng file vào file tạm, kiểm tra kích thước và hash, đọc lô 128 dòng rồi tạo ứng viên từ từng văn bản. |
| 04 | `select_sample()` · `_families()` · `_select()` | [Chọn và chia mẫu](../evaluation/sampling.py#L207) · [Gom nhóm](../evaluation/sampling.py#L144) · [Chọn ứng viên](../evaluation/sampling.py#L172) | Kiểm tra ID trùng, tính nhóm độ dài, ưu tiên các cờ ít ứng viên và chia tập theo nhóm văn bản. |
| 05 | `load_profile_baseline()` | [select_evaluation_sample.py](../scripts/select_evaluation_sample.py#L98) | Khi có đủ URI và SHA-256, đọc thống kê độ dài HTML từ report `content` để ghi kèm vào báo cáo chọn mẫu. |
| 06 | `write_sample()` · `_create_once()` | [Ghi sample](../scripts/select_evaluation_sample.py#L125) · [Ghi file](../scripts/select_evaluation_sample.py#L109) | Tính `sample_id` và các hash, ghi hai file JSON và tạo hai file JSONL nếu chưa có. |

## 4. Data Flow

### Đầu vào đọc từ đâu

| Dữ liệu | Nguồn | Dùng để làm gì |
| --- | --- | --- |
| `completion.json` | `s3://ops/silver-reconcile-documents/<silver_build_id>/<execution_id>/<reconcile_attempt_id>/completion.json` | Xác minh đúng attempt đã `SUCCEEDED`, lấy `build_request_ref`, `build_request_sha256` và `outputs.documents`. |
| Build request và Bronze plan | Ref và hash đi từ checkpoint đến build request, rồi đến `plan_ref` và `plan_sha256` | Đối chiếu build, execution và snapshot. Lấy `source_repo_id` và `source_revision` để truy lại đúng nguồn đã dùng. |
| `documents/part-*.parquet` | `outputs.documents.files` trỏ vào `s3://silver/builds/<silver_build_id>/executions/<execution_id>/reconcile-documents/<reconcile_attempt_id>/documents/` | Đọc `id`, `title`, `so_ky_hieu`, `loai_van_ban`, `co_quan_ban_hanh`, `content_status`, `content_html`, `metadata_locator` và `content_locator`. |
| `content.json` P2-01, tùy chọn | `--profile-report-ref` và `--profile-report-sha256` | Ghi `profile_baseline` vào report gồm số dòng và thống kê độ dài HTML. Quy tắc chọn mẫu dùng độ dài tính trực tiếp từ `documents`. |

Các URI trong bảng dùng tên bucket mặc định. CLI đọc đúng file Parquet được liệt kê trong checkpoint. Manifest giữ locator để truy lại dữ liệu gốc, còn `content_html` được dùng trong lúc nhận diện dấu hiệu và tính độ dài. [Đọc nguồn](../scripts/select_evaluation_sample.py#L41) · [Cột và locator](../evaluation/sampling.py#L93)

### Quy tắc chọn và chia mẫu

| Cờ | Khi nào được gắn |
| --- | --- |
| `ordinary` | Văn bản chưa có cờ nào sau khi xét nội dung và độ dài. |
| `table`, `complex_table` | Phát hiện thẻ bảng. Bảng lồng nhau hoặc có ô gộp hàng/cột được gắn thêm cờ phức tạp. |
| `appendix`, `multiple_components` | Có dòng bắt đầu theo mẫu tiêu đề phụ lục, hoặc có ít nhất hai tiêu đề loại phần khác nhau hay ít nhất hai dòng `Điều 1`. |
| `html_difficult` | HTML gặp lỗi khi đọc, có thẻ bảng đóng dư, bảng hoặc thẻ `script`/`style` còn mở, hoặc HTML có nội dung nhưng không trích được phần chữ. |
| `long` | Độ dài phần chữ lớn hơn ngưỡng p90 tính từ các văn bản có phần chữ trong danh mục. |
| `html_empty` | `content_status` là `matched` nhưng HTML rỗng hoặc chỉ có khoảng trắng. |
| `missing_content_in_snapshot`, `content_conflict` | Lấy trực tiếp từ `content_status` do P2-04 ghi. |

Mặc định script chọn tối đa 1.000 ID bằng `seed: 42`. Một ID có thể thỏa nhiều cờ và góp vào nhiều chỉ tiêu. Script ưu tiên cờ ít ứng viên trước, sau đó chia các suất còn lại theo tỷ lệ ứng viên theo loại văn bản và nhóm độ dài. Nếu có ít hơn 1.000 ứng viên hoặc một cờ không đủ mẫu, report ghi số lượng thiếu. [Cấu hình mặc định](../configs/evaluation-sample.yaml) · [Quy tắc chọn](../evaluation/sampling.py#L172) · [Cờ HTML](../evaluation/sampling.py#L25)

Các văn bản trùng dấu vân tay nội dung, cùng số hiệu và cơ quan, hoặc cùng tiêu đề đủ dài, loại văn bản và cơ quan được xếp vào cùng `group_id`. Mỗi nhóm được giữ nguyên trong `dev` hoặc `holdout` để các văn bản tương tự không nằm ở cả hai tập. `holdout_percent: 20` là mục tiêu theo số văn bản, tỷ lệ thực tế phụ thuộc kích thước nhóm. Nếu toàn bộ mẫu thuộc cùng một nhóm thì nhóm đó vào `dev`. [Gom nhóm](../evaluation/sampling.py#L144) · [Chia tập](../evaluation/sampling.py#L228)

### File đầu ra

| Đường dẫn mặc định | Nội dung |
| --- | --- |
| `evaluation/manifests/<sample_id>/manifest.json` | Nguồn và cấu hình của lần chọn mẫu, `selection_sha256` và `documents[]`. Mỗi mục giữ ID, metadata để nhận diện, trạng thái content, locator, cờ, độ dài, `group_id` và `split`. |
| `evaluation/manifests/<sample_id>/selection-report.json` | Tổng số ứng viên và mẫu đã chọn, số lượng theo cờ, loại văn bản, cơ quan, nhóm độ dài và split. Ghi thêm `target_shortfall`, `flag_shortfalls`, ngưỡng độ dài, `selection_sha256` và `manifest_sha256`. |
| `evaluation/labels/<sample_id>/structure.jsonl` | File khởi tạo trống cho nhãn cấu trúc. Khi gán nhãn, ghi ID, split, hành động mong đợi, ví dụ các phần, điều hoặc bảng mong đợi, và bằng chứng từ nguồn. |
| `evaluation/labels/<sample_id>/retrieval.jsonl` | File khởi tạo trống cho câu hỏi, câu trả lời mong đợi và vị trí bằng chứng trong văn bản nguồn. |

`selection_sha256` nhận diện snapshot và danh sách `id`, `split`, `group_id`. `manifest_sha256` là hash của toàn bộ file manifest. `sample_id` còn phụ thuộc phiên bản chọn mẫu, nguồn đầu vào, cấu hình và report profile nếu được cung cấp. [Tính hash và ghi file](../scripts/select_evaluation_sample.py#L125)

## 5. Example Data

Ví dụ ba dòng rút gọn trong `manifest.json → documents[]`. Các ID chỉ dùng để minh họa.

| `id` | `content_status` | `flags` | `group_id` | `split` |
| --- | --- | --- | --- | --- |
| `00123` | `matched` | `appendix`, `complex_table`, `table` | `00123` | `dev` |
| `00124` | `matched` | `appendix`, `complex_table`, `table` | `00123` | `dev` |
| `00728` | `missing_content_in_snapshot` | `missing_content_in_snapshot` | `00728` | `holdout` |

Nếu `00123` và `00124` thuộc cùng nhóm, cả hai đi vào `dev`. Khi gán nhãn cấu trúc cho `00123`, người gán nhãn mở nguồn theo locator và chỉ ra điều, mục hoặc bảng parser phải nhận diện. Với `00728`, nhãn có thể ghi `expected_action = skip_parse` cùng lý do thiếu HTML. Nếu tạo câu hỏi từ bảng của `00123`, nhãn truy xuất có thể neo đáp án vào phụ lục, dòng và cột chứa đáp án. [Ví dụ JSONL](../evaluation/README.md#file-đầu-ra)
