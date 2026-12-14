# Workflow · Parse Document · P3-04

## 1. Overview

- **Purpose** · Từ một dòng `documents`, tạo bản ghi cho build hiện tại và gắn vị trí vào kết quả parse. Ví dụ, từ ô có giá trị `100` có thể tìm lại đúng chữ `100` trong văn bản, kể cả khi số đó xuất hiện nhiều lần.
- **Trigger** · Bên gọi truyền một dòng đã [đối soát ở P2-04](07_reconcile_documents_flow.md). Hiện [test](../tests/test_parse_artifacts.py#L16) gọi hàm trực tiếp. [P3-04](../docs/implementation-roadmap.md#L99) chưa có task Airflow hay Spark job riêng.
- **Entry Point** · Bên gọi chuẩn bị `parser_spec = make_parser_spec()` rồi gọi [`parse_document(document, context, parser_spec)`](../silver/parser/artifacts.py#L114) cho từng văn bản.
- **Input** · `document` chứa ID, HTML, trạng thái ghép và hai locator nguồn. `context` cho biết nguồn, build và snapshot. `parser_spec` mô tả phiên bản parser đang chạy.
- **Output** · Một dict có hai key. `build_document` ghi nhận kết quả xử lý của dòng này. `parse_artifact` chứa nội dung đã phân tích khi thành công, còn lại là `None`. Hàm trả dữ liệu trong bộ nhớ, chưa đọc hoặc ghi Parquet, MinIO hay PostgreSQL.
- **Related modules** · [HTML blocks](10_html_blocks_flow.md) → [Cấu trúc pháp lý](11_legal_structure_flow.md) → [Bảng](12_legal_tables_flow.md) · [Định danh](../silver/identity.py#L35) · [Đóng gói kết quả](../silver/parser/artifacts.py#L96) · [Vị trí ký tự](../silver/parser/spans.py#L17).

## 2. Execution Flow

```mermaid
flowchart TD
    A["Bên gọi chuẩn bị parser_spec"] --> B["parse_document nhận một dòng documents và context"]
    B --> C["Tạo document_key, hash HTML gốc nếu có và document_version_id"]
    C --> D["Khởi tạo build_document và parse_artifact rỗng"]
    D --> E{"matched và chuỗi HTML còn ký tự sau strip?"}
    E -->|Không| S["Trả skipped cùng lý do"]
    E -->|Có| F{"Toàn bộ parser_spec khớp runtime?"}
    F -->|Không| V["Ném ValueError"]
    F -->|Có| G["Tính parse_artifact_id rồi gọi parse_html_blocks"]
    G --> H{"Có kết quả parsed?"}
    H -->|Không| X["Trả failed cùng mã lỗi HTML"]
    H -->|Có| I["Dựng cấu trúc pháp lý rồi trích bảng"]
    I --> J["Ghép normalized_text và lập chỉ mục vị trí block"]
    J --> K["Gắn source_spans và kiểm tra chữ của mention, ô bảng"]
    K --> L["Tạo node_id, nối node cha, mention và bảng"]
    L --> M["Trả build_document và parse_artifact cùng parse_artifact_id"]
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `make_parser_spec()` → `_runtime_spec()` | [artifacts.py](../silver/parser/artifacts.py#L38) · [cache](../silver/parser/artifacts.py#L17) | Tạo bản sao cấu hình. Tiến trình chỉ tính cấu hình gốc một lần. |
| 02 | `parse_document()` → `make_document_key()`, `make_document_version_id()` | [Điểm vào](../silver/parser/artifacts.py#L114) · [Khóa](../silver/parser/artifacts.py#L43) · [Phiên bản](../silver/parser/artifacts.py#L52) | Giữ số 0 đầu ID, tính SHA-256 của HTML gốc mã hóa UTF-8 nếu có và lập bản ghi build trước khi xét bỏ qua. |
| 03 | `_runtime_spec()` → `make_parse_artifact_id()` | [Điều kiện](../silver/parser/artifacts.py#L128) · [ID artifact](../silver/parser/artifacts.py#L63) | Chỉ kiểm tra spec và tính ID artifact khi trạng thái là `matched` và HTML có nội dung. |
| 04 | `parse_html_blocks()` → `_parse_content()` | [html_blocks.py](../silver/parser/html_blocks.py#L177) · [artifacts.py](../silver/parser/artifacts.py#L96) | Chuyển HTML thành các block theo thứ tự DOM. Chỉ chuyển tiếp nếu parser trả `parsed`. |
| 05 | `build_legal_structure()` → `extract_legal_tables()` | [legal_structure.py](../silver/parser/legal_structure.py#L179) · [legal_tables.py](../silver/parser/legal_tables.py#L203) | Xác định điều, khoản, chỗ nhắc đến điều khác và chủ sở hữu từng bảng. |
| 06 | `build_normalized_text()` → `visit()`, `append()`, `_span()` | [spans.py](../silver/parser/spans.py#L13) | Duyệt cây block, ghép chữ, lưu khoảng ký tự trên block và lập chỉ mục tra cứu. |
| 07 | `attach_structure_spans()` → `attach_table_spans()` | [Cấu trúc](../silver/parser/spans.py#L85) · [Bảng](../silver/parser/spans.py#L124) | Gắn vị trí cho từng đối tượng. Cắt lại chữ của từng mention và ô để so với nội dung đã trích. |
| 08 | `_link_nodes()` → `make_node_id()` | [Liên kết](../silver/parser/artifacts.py#L79) · [ID node](../silver/parser/artifacts.py#L72) | Tạo ID theo artifact, giữ ID cục bộ và cập nhật liên kết cha, nguồn của mention, chủ sở hữu bảng. |
| 09 | `parse_document()` | [Trả kết quả](../silver/parser/artifacts.py#L152) | Đặt `parse_status = parsed`, ghi ID artifact vào bản ghi build và trả cả hai dict. |

## 4. Data Flow

| Function | Input | Output | Transformation |
| --- | --- | --- | --- |
| `make_parser_spec()` | Runtime hiện tại | `parser_spec` | Ghi phiên bản, mã băm code và thư viện để đối chiếu khi parse. |
| `parse_document()` | `document`, `context`, `parser_spec` | `build_document`, `parse_artifact` | Tách thông tin của lần build khỏi nội dung parse. |
| `build_normalized_text()` | `parsed['blocks']` | `normalized_text`, `index` | Gắn `source_spans` trực tiếp vào block. Chỉ mục tạm dùng khóa `(order, child_path)` để tìm block và các khoảng của từng dòng. |
| `_resolve()` · `_source_spans()` | Chỉ mục và vị trí nguồn | Block, dòng hoặc khoảng ký tự | [Tìm đúng block và kiểm tra DOM](../silver/parser/spans.py#L58), sau đó đổi vị trí trong dòng thành vị trí trong toàn văn bản. |
| `_cell_spans()` · `_check_text()` | Block ô, text và các khoảng | Các khoảng của ô, hoặc lỗi nếu chữ lệch | [Bỏ qua bảng lồng khi lấy chữ ô cha](../silver/parser/spans.py#L115). [Ghép các lát cắt bằng xuống dòng](../silver/parser/spans.py#L79) để kiểm tra ô và mention. |
| `_link_nodes()` | ID artifact, cấu trúc, bảng | Cập nhật tại chỗ | Nối các tham chiếu với ID mới của node trong cùng artifact. |

### Các key đầu vào

- **`document`** · `id` dạng chuỗi, `content_status`, `content_html`, `metadata_locator`, `content_locator`. Phiên bản văn bản cần `metadata_locator.row_hash` và `metadata_locator.row_hash_version`. Khi thiếu content, `content_locator` có thể là `None`.
- **`context`** · `namespace` là repo ID nguồn, `silver_build_id`, `snapshot_id`. Bên gọi truyền dict này trực tiếp.
- **`parser_spec`** · `parser_version`, `structure_version`, `table_version`, `span_version`, `normalization` là `NFC`, `code_hashes`, `dependencies`, `parser_spec_hash`. [Code tính spec](../silver/parser/artifacts.py#L19) băm năm file `html_blocks.py`, `legal_structure.py`, `legal_tables.py`, `spans.py`, `artifacts.py` và ghi phiên bản Python, Unicode, lxml, libxml2.

### Phân biệt các ID

| Trường | Tạo từ | Ví dụ về thay đổi |
| --- | --- | --- |
| `document_key` | `namespace` và `id` gốc | `repo:00123` khác `repo:123`. |
| `document_version_id` | Khóa văn bản, hash và phiên bản hash metadata, trạng thái content, hash HTML | Chỉ đổi hash metadata thì phiên bản văn bản đổi. |
| `parse_artifact_id` | Khóa văn bản, hash HTML gốc, hash spec | Chỉ đổi metadata thì ID này giữ nguyên. Đổi HTML gốc hoặc dùng phiên bản parser mới với spec tương ứng thì ID đổi. |
| `node_id` | ID artifact và ID cục bộ như `c1:n1` | Hai node cùng tên “Điều 1” ở hai component có ID cục bộ khác nhau nên có ID khác nhau. |

Chỉ đổi build, snapshot hoặc đường dẫn Bronze thì các ID trên giữ nguyên nếu các đầu vào tính ID vẫn như cũ. [Test định danh](../tests/test_parse_artifacts.py#L31) kiểm tra trường hợp này. Hiện hàm vẫn chạy parser cho dòng đủ điều kiện. Việc tra cứu artifact đã lưu thuộc [P5-02](../docs/implementation-roadmap.md#L175).

### Đọc source_spans

- Mỗi khoảng `{"start": 13, "end": 19}` tương ứng `normalized_text[13:19]`. Đếm ký tự Unicode từ 0, lấy đến trước vị trí 19. `dom_path` chỉ vị trí trong cây HTML, còn khoảng ký tự dùng trên chuỗi đã ghép.
- Giữa các block cấp ngoài và giữa các phần tử con thông thường có `\n`. Giữa các ô cùng hàng có `\t`. Ô rỗng vẫn giữ vị trí. Chữ của ô gộp chỉ xuất hiện một lần.
- Với một dòng, [`_source_spans()`](../silver/parser/spans.py#L65) ưu tiên `match_start/end` của mention, rồi đến `line_start/end` của đoạn, mặc định lấy cả dòng. Số dòng bắt đầu từ 1. Thiếu `line` thì dùng khoảng của cả block.
- Node thường giữ nguồn trực tiếp. Component gom thêm nguồn từ các node của nó. `replacement_quote` gom thêm nguồn của các node bên trong đoạn trích. Một ô chứa “Trước”, bảng con, “Sau” có hai khoảng chữ riêng cho ô cha. Bảng con có khoảng riêng. [Test bảng lồng](../tests/test_parse_artifacts.py#L104)

### Các key đầu ra

| Đối tượng | Key |
| --- | --- |
| `build_document` | `silver_build_id`, `snapshot_id`, `document_key`, `document_version_id`, `content_status`, `metadata_locator`, `content_locator`, `parse_artifact_id`, `parse_status`, `error_code` |
| `parse_artifact` khi thành công | `document_key`, `parse_artifact_id`, `html_hash`, `parser_spec_hash`, `status`, `structure_status`, `parser_version`, `structure_version`, `table_version`, `span_version`, `normalized_text`, `blocks`, `components`, `nodes`, `mentions`, `tables`, `warnings` |
| Vị trí trong artifact | Block, component, node, từng ref trong `sources`, mention, bảng và ô có `source_spans` là danh sách các cặp `start`, `end`. |
| Liên kết trong artifact | Node giữ `id`, `parent_id` và thêm `node_id`, `parent_node_id`. Nếu cha là component thì `parent_node_id = None`. Mention giữ `local_source_node_id` và `source_node_id`. Bảng giữ `local_owner_node_id` và `owner_node_id`. |

### Example Data

Ví dụ rút gọn hai locator đầu vào như trong test. Văn bản có một điều, một lần nhắc đến Điều 5 và một bảng phí.

```python
from silver.parser.artifacts import make_parser_spec, parse_document

document = {
    'id': '00123', 'content_status': 'matched',
    'content_html': ('<p>Điều 1. Theo Điều 5.</p>'
                     '<table><tr><th>Phí</th></tr><tr><td>100</td></tr></table>'),
    'metadata_locator': {'row_hash': 'M1', 'row_hash_version': 'v1'},
    'content_locator': {'bronze_run_id': 'R1'},
}
context = {'namespace': 'repo', 'silver_build_id': 'B1', 'snapshot_id': 'S1'}
result = parse_document(document, context, make_parser_spec())
build = result['build_document']
artifact = result['parse_artifact']
text = artifact['normalized_text']
mention = artifact['mentions'][0]
cell = artifact['tables'][0]['cells'][1]
```

| Giá trị lấy từ kết quả | Kết quả |
| --- | --- |
| `build['document_key']` | `'repo:00123'` |
| `build['parse_status']`, `artifact['structure_status']` | `'parsed'`, `'structured'` |
| `build['parse_artifact_id'] == artifact['parse_artifact_id']` | `True` |
| `text` | `'Điều 1. Theo Điều 5.\nPhí\n100'` |
| `mention['source_spans']` | `[{'start': 13, 'end': 19}]` → `text[13:19]` lấy được `'Điều 5'` |
| `cell['child_path']`, `cell['source_spans']` | `[1, 0]`, `[{'start': 25, 'end': 28}]` → `text[25:28]` lấy được `'100'` |
| `mention['local_source_node_id']`, `artifact['tables'][0]['local_owner_node_id']` | Cả hai là `'c1:n1'` vì lời dẫn và bảng đều nằm trong Điều 1. |

## 6. Error Handling

```mermaid
flowchart TD
    A["parse_document"] --> B{"Khóa nguồn và dữ liệu đầu vào hợp lệ?"}
    B -->|Namespace hoặc ID sai| V["Ném ValueError về bên gọi"]
    B -->|Thiếu key hoặc lỗi ngoài các nhánh đã bắt| U["Ngoại lệ truyền về bên gọi"]
    B -->|Có| C{"content_status là matched?"}
    C -->|Không| D["skipped · content_status viết hoa"]
    C -->|Có| E{"HTML là None, rỗng hoặc chỉ có khoảng trắng?"}
    E -->|Có| F["skipped · EMPTY_HTML"]
    E -->|Không| G{"Spec trùng runtime?"}
    G -->|Không| V
    G -->|Có| H["Chạy parser và xử lý nội dung"]
    H -->|HTML parser trả lỗi| I["failed · HTML_PARSE_ERROR hoặc NO_CONTENT_BLOCKS"]
    H -->|SpanError| J["failed · INVALID_SOURCE_SPAN"]
    H -->|RecursionError| K["failed · HTML_NESTING_TOO_DEEP"]
    H -->|Thành công, có thể kèm warnings| L["parsed · structured hoặc blocks_only"]
    D --> M["Giữ build_document, parse_artifact_id và parse_artifact đều None"]
    F --> M
    I --> M
    J --> M
    K --> M
```
