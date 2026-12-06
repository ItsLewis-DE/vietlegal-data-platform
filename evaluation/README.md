# P2-08 — Bộ mẫu đánh giá parser và RAG

Chạy lệnh từ thư mục gốc của repo với môi trường Python của dự án. Lấy cả hai
trường `reconcile_completion_ref` và `reconcile_completion_sha256` từ kết quả
task P2-04 `reconcile_documents` hoặc pointer cuối của DAG.

```bash
python -m scripts.select_evaluation_sample \
  --checkpoint-ref 's3://ops/silver-reconcile-documents/.../completion.json' \
  --checkpoint-sha256 '<reconcile_completion_sha256>'
```

Lệnh dùng tài khoản Silver từ môi trường hoặc `.env` và kết nối `MINIO_ENDPOINT`
hoặc `http://127.0.0.1:<MINIO_API_PORT>`. Truyền `--endpoint` khi cần dùng địa chỉ khác.
Lệnh xác minh checkpoint, build request, Bronze plan và kích thước/SHA-256 của
từng Parquet trong `outputs.documents.files`. Nó tải từng Parquet vào file tạm
và đọc theo lô. Có thể thêm `--profile-report-ref` và `--profile-report-sha256`
của `content.json` ở P2-01 để report lưu thêm phân bố độ dài HTML.

## Quy tắc chọn mẫu

- Mục tiêu mặc định là 1.000 ID. Seed, tỷ lệ `holdout` và số mẫu tối thiểu
  theo cờ nằm trong [cấu hình](../configs/evaluation-sample.yaml).
- Các cờ gồm ca thường, nội dung dài, bảng, bảng phức tạp, dấu hiệu phụ lục
  hoặc nhiều phần kèm theo, HTML khó, HTML rỗng, thiếu content và content
  xung đột. Một văn bản có thể mang cả `appendix` và `complex_table`.
- Lệnh ưu tiên đủ mẫu cho các cờ hiếm. Những suất còn lại được chia theo loại
  văn bản và độ dài phần chữ nhìn thấy. Report ghi nhóm nào thiếu mẫu.
- Các bản có cùng số hiệu và cơ quan, có cùng phần chữ sau khi bỏ markup hoặc
  có cùng tiêu đề đủ dài trong cùng loại và cơ quan được giữ cùng `dev` hoặc
  `holdout`. Tỷ lệ thực tế phụ thuộc vào kích thước các nhóm nhận diện được.

## File đầu ra

```text
evaluation/
  manifests/<sample_id>/manifest.json
  manifests/<sample_id>/selection-report.json
  labels/<sample_id>/structure.jsonl
  labels/<sample_id>/retrieval.jsonl
```

`manifest.json` giữ ID đã chọn, split, locator về Bronze, snapshot và commit
nguồn. `selection_sha256` nhận diện danh sách ID, nhóm và split. SHA-256 của
toàn file manifest nằm trong `selection-report.json`, cùng số lượng ứng viên
và phân bố mẫu. Chạy lại cùng đầu vào và cấu hình giữ các nhãn đã điền.

Hai file `.jsonl` được khởi tạo để gán nhãn từ nguồn, mỗi dòng là một JSON.
Dùng ID có trong manifest và giữ split đã ghi. Ví dụ minh họa cho parser
ghi vị trí mong đợi của mục `Điều 1`. Khi thiếu HTML hoặc có xung đột, dùng
`expected_action = skip_parse` cùng `reason` từ nguồn.

```jsonl
{"doc_id":"00123","split":"dev","expected_action":"parse","expected_components":[{"heading":"QUYẾT ĐỊNH","articles":["Điều 1"]},{"heading":"PHỤ LỤC I","articles":["Điều 1"]}],"evidence":[{"component":"PHỤ LỤC I","quote":"Điều 1. Mức phí"}],"review_status":"pending"}
```

Câu hỏi RAG neo đáp án vào đoạn, điều khoản hoặc ô bảng để có thể chấm lại
khi đổi cách chia chunk.

```jsonl
{"question_id":"q-001","split":"dev","question":"Mức phí của mục X là bao nhiêu?","expected_answer":"50.000 đồng","evidence":[{"doc_id":"00123","section":"PHỤ LỤC I","table_caption":"Bảng mức phí","row_label":"Mục X","column_label":"Mức phí","quote":"50.000 đồng"}],"review_status":"pending"}
```

Mốc của roadmap là bắt đầu với ít nhất 100 văn bản có nhãn cấu trúc và 120
câu hỏi có bằng chứng. Nhãn do trợ lý chuẩn bị mang `review_status: pending`.
Người kiểm tra có thể đổi sang `reviewed` sau khi đã đối chiếu với nguồn.
Dùng `dev` để chỉnh parser và giữ `holdout` để đánh giá.
