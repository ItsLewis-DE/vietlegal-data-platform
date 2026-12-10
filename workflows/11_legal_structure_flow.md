# Workflow · Build Legal Structure

## 1. Overview

- **Purpose** · Từ các HTML block, tạo component của văn bản, cây phần/chương/mục/điều/khoản/điểm và danh sách đoạn nhắc đến điều khoản, kèm vị trí nguồn.
- **Trigger** · Bên gọi truyền dict từ `parse_html_blocks()`. Trong repo hiện tại, tìm kiếm chỗ gọi chỉ thấy định nghĩa hàm này.
- **Entry Point** · `build_legal_structure(parsed)` trong `silver/parser/legal_structure.py`. Phiên bản là `legal-structure-v1`.
- **Input** · Dict parser gồm `parser_version`, `status`, `blocks`, `warnings` và `error_code` nếu parse thất bại. Xem [luồng HTML blocks](10_html_blocks_flow.md).
- **Output** · Dict có `structure_version`, `parser_version`, `status`, `components`, `nodes`, `mentions`, `warnings`; thêm `error_code` khi truyền tiếp lỗi parser. Các ref trong kết quả trỏ về block nguồn đầu vào.
- **Related modules** · `silver/parser/legal_structure.py`, `silver/parser/html_blocks.py`, `re`. Hàm nhận và trả dict trong bộ nhớ, bên gọi quản lý đọc/ghi.

## 2. Execution Flow

```mermaid
flowchart TD
    A["Nhận dict parsed từ parser HTML"] --> B["Tạo _Tree và sao chép warnings"]
    B --> C{"status là parsed?"}
    C -->|Không| D["Trả failed và error_code đầu vào"]
    C -->|Có| E["_units tạo danh sách ref, kind, text theo thứ tự"]
    E --> F["Duyệt từng unit"]
    F --> G{"Có text?"}
    G -->|Không| H["Gắn nguồn vào component hoặc node hiện tại"]
    H --> I["Với bảng, đọc chữ trong ô để tìm mentions"]
    G -->|Có| J{"Dòng mở quote sau lời dẫn sửa đổi?"}
    J -->|Có| K["Tạo replacement_quote và lưu stack ngoài"]
    J -->|Không| L["Theo dõi quote đang mở hoặc nhận diện component"]
    K --> L
    L --> M["Nhận diện heading và cập nhật stack cha con"]
    M --> N["Gắn sources và trích mentions trong phần chữ"]
    N --> O["Đóng quote hoặc chuẩn bị quote cho unit kế tiếp"]
    I --> P{"Còn unit?"}
    O --> P
    P -->|Có| F
    P -->|Hết| Q["Cảnh báo quote chưa đóng nếu có"]
    Q --> R["Trả structured hoặc blocks_only cùng components, nodes, mentions và warnings"]
```

## 4. Data Flow

| Function | Input | Output | Transformation |
| --- | --- | --- | --- |
| `_units()` | Block, order và đường dẫn con | Iterator tuple `(ref, kind, text)` | Text chia dòng không rỗng, lời dẫn quote cùng dòng chia segment. Bảng có text unit bằng chuỗi rỗng và kind là table_role. |
| `_component_kind()` | Dòng hiện tại, dòng tiếp theo và first | Chuỗi type hoặc chuỗi rỗng | Dùng mẫu tiêu đề văn bản, phụ lục và dòng kèm theo. |
| `_heading()` | Một dòng chữ | `(kind, label)` hoặc `('', '')` | Nhận diện nhãn ở đầu dòng. |
| `_Tree.open_heading()` | Kind, label và ref | Cập nhật nodes/stack/warnings | Gỡ các cấp ngang hoặc sâu hơn trước khi tạo node mới. |
| `_mentions()` | Text, ref, owner và số ID kế tiếp | List dict mention | Nhận diện điểm/khoản/điều và vai trò theo ngữ cảnh chữ liền kề. |
| `_table_text()` | Bảng và ref | Iterator `(location, line)` | Duyệt chữ ở cây block con, bổ sung child_path và dòng. |
| `build_legal_structure()` | Dict kết quả parser | Dict cấu trúc | Gom components, nodes, mentions và cảnh báo. |

### Các key đầu ra

- **Kết quả cấp ngoài** · `structure_version`, `parser_version`, `status`, `components`, `nodes`, `mentions`, `warnings`. Khi đầu vào có status khác parsed, trả thêm `error_code` và ba list dữ liệu rỗng.
- **Component** · `id`, `type`, `title`, `sources`; thêm `heading_source` khi có ref tiêu đề. ID dạng `c1`. Type có `document`, `decision`, `regulation`, `guidance`, `charter`, `appendix`.
- **Node** · `id`, `component_id`, `parent_id`, `type`, `label`, các trường ref và `sources`. ID dạng `c1:n1`, số n lấy theo tổng nodes trong document. Type có `part`, `chapter`, `section`, `subsection`, `article`, `clause`, `point`, `replacement_quote`.
- **Replacement quote** · Ngoài các key node còn có `target_mention_ids`, `source_blocks`. Các node bên trong quote được tạo trong stack riêng, rồi code khôi phục stack ngoài khi đóng quote.
- **Ref nguồn** · `block`, `dom_path`; thêm `child_path` khi có đường dẫn con, `line` với text line, `segment` khi chia lời dẫn quote cùng dòng. Source của unit phi chữ thêm `role` là kind của unit.
- **Mention** · `id`, `source_node_id`, `component_id`, các trường ref, `text`, `article`, `clause`, `point`, `role`. ID dạng `m1`. Giá trị điều/khoản/điểm có thể là null nếu không nêu trong đoạn khớp. `role` thuộc `amendment_target`, `reference`, `unspecified`.
- **Warnings** · Giữ cảnh báo parser và thêm `UNCERTAIN_PARENT`, `REPEATED_LABEL` với `label` và ref; `UNCLOSED_REPLACEMENT_QUOTE` có `block`.

### Quy tắc thực thi chính

Đối với table, parser sẽ giữ nguyên bảng. Gắn bảng vào đúng nút cha (layhout_header/ layout_footer thì gắn vào component['sources'], nếu mà gặp bảng data thì gắn vào owner['sources'] kèm role: 'data'). Sau đó bắt đầu quét các ô bên trong bảng để tìm mention. Để gắn mention vào trong tree thì mỗi mention còn có id,owner, dựa vào câu trước và câu sau  để phân role. Đối với trường điều, khoản thì có mục điều, khoản. Lúc đầu văn bản sẽ kiểm tra có phải table k, nếu là table thì sẽ kiểm tra table đó. Rồi kiểm tra coi dòng này có bắt đầu quote k (nếu mà có thì khai báo các trường mặc định cho quote đó).
### Example Data

Đầu vào của hai module nối tiếp.

```python
from silver.parser.html_blocks import parse_html_blocks
from silver.parser.legal_structure import build_legal_structure

html = '<h1>QUYẾT ĐỊNH</h1><p>Điều 1. Phạm vi áp dụng</p><p>1. Thực hiện theo Điều 2.</p>'
parsed = parse_html_blocks(html)
structure = build_legal_structure(parsed)
```

Đầu vào parsed đầy đủ ở [ví dụ HTML blocks](10_html_blocks_flow.md#example-data). Kết quả thực thi của build_legal_structure với ví dụ đó.

```json
{
  "structure_version": "legal-structure-v1",
  "parser_version": "legal-html-blocks-v2",
  "status": "structured",
  "components": [
    {
      "id": "c1",
      "type": "decision",
      "title": "QUYẾT ĐỊNH",
      "sources": [
        {
          "block": 1,
          "dom_path": "/html/body/h1",
          "line": 1
        }
      ],
      "heading_source": {
        "block": 1,
        "dom_path": "/html/body/h1",
        "line": 1
      }
    }
  ],
  "nodes": [
    {
      "id": "c1:n1",
      "component_id": "c1",
      "parent_id": "c1",
      "type": "article",
      "label": "Điều 1",
      "block": 2,
      "dom_path": "/html/body/p[1]",
      "line": 1,
      "sources": [
        {
          "block": 2,
          "dom_path": "/html/body/p[1]",
          "line": 1
        }
      ]
    },
    {
      "id": "c1:n2",
      "component_id": "c1",
      "parent_id": "c1:n1",
      "type": "clause",
      "label": "1.",
      "block": 3,
      "dom_path": "/html/body/p[2]",
      "line": 1,
      "sources": [
        {
          "block": 3,
          "dom_path": "/html/body/p[2]",
          "line": 1
        }
      ]
    }
  ],
  "mentions": [
    {
      "id": "m1",
      "source_node_id": "c1:n2",
      "component_id": "c1",
      "block": 3,
      "dom_path": "/html/body/p[2]",
      "line": 1,
      "text": "Điều 2",
      "article": "2",
      "clause": null,
      "point": null,
      "role": "reference"
    }
  ],
  "warnings": []
}
```