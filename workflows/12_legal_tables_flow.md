# Workflow · Extract Legal Tables

## 1. Overview

- **Purpose** · Trích bảng dữ liệu từ HTML blocks, xác định component/node sở hữu, header, tọa độ ô, nhãn hàng và đơn vị để phục vụ các bước xử lý sau.
- **Trigger** · Bên gọi cung cấp kết quả HTML parser và kết quả cấu trúc pháp lý cho cùng một document. Các test hiện gọi ba hàm liên tiếp. Module hiện chưa được gọi trong DAG. [Test](../tests/test_legal_tables.py#L7)
- **Entry Point** · `extract_legal_tables(parsed, structure)`. [Mã nguồn](../silver/parser/legal_tables.py#L196)
- **Input** · `parsed` là dict từ `parse_html_blocks()`, gồm `parser_version`, `status`, `blocks`, `warnings`. `structure` là dict từ `build_legal_structure()`, gồm `structure_version`, `components`, `nodes`, `warnings`. Cả hai cần mô tả cùng một document.
- **Output** · Dict trong bộ nhớ gồm `table_version`, `parser_version`, `structure_version`, `status`, `tables`, `warnings`, thêm `error_code` khi HTML parse thất bại. Việc lưu file do bên gọi thực hiện.
- **Related modules** · [HTML blocks](10_html_blocks_flow.md), [cấu trúc pháp lý](11_legal_structure_flow.md), `silver/parser/legal_tables.py`.

## 2. Execution Flow

```mermaid
flowchart TD
    A["Nhận parsed và structure"] --> B["Sao chép warnings và thiết lập phiên bản"]
    B --> C{"HTML status là parsed?"}
    C -->|Không| D["Trả failed, error_code và tables rỗng"]
    C -->|Có| E["Gom sources của components và nodes, sắp theo vị trí"]
    E --> F["Tìm block gốc theo order và child_path"]
    F --> G{"Source có role data?"}
    G -->|Không| H["Thu thập tối đa hai dòng kề trước cùng owner"]
    G -->|Có| I["_extract lấy caption, đơn vị và các hàng"]
    I --> J["Đặt tọa độ ô, theo dõi rowspan và colspan, tìm bảng lồng"]
    J --> K["Xác định hàng header và thông tin cột"]
    K --> L["Gắn role, nhóm hàng, nhãn hàng và đơn vị cho ô"]
    L --> M["Ghi bảng, đệ quy xử lý bảng lồng"]
    M --> H
    H --> N{"Còn source?"}
    N -->|Có| F
    N -->|Không| O["Sắp xếp theo block và child_path, trả extracted"]
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `extract_legal_tables()` | [legal_tables.py](../silver/parser/legal_tables.py#L196) | Sao chép warnings, tìm và sắp sources, chọn bảng có role data. |
| 02 | `_source_order()` · `_extract()` | [Thứ tự nguồn](../silver/parser/legal_tables.py#L192) · [Trích bảng](../silver/parser/legal_tables.py#L172) | Giữ thứ tự block, xác định owner, trích bảng cha và đệ quy bảng lồng. |
| 03 | `_caption_unit()` · `_text()` | [Caption và đơn vị](../silver/parser/legal_tables.py#L60) · [Đọc chữ](../silver/parser/legal_tables.py#L28) | Tìm caption và đơn vị, đọc chữ ô/caption theo thứ tự DOM. |
| 04 | `_rows()` · `_place_cells()` · `_span()` · `_nested_tables()` | [Hàng](../silver/parser/legal_tables.py#L36) · [Đặt ô](../silver/parser/legal_tables.py#L76) · [Span](../silver/parser/legal_tables.py#L18) · [Bảng lồng](../silver/parser/legal_tables.py#L46) | Đọc hàng, đặt ô theo rowspan/colspan và lưu vị trí bảng con. |
| 05 | `_header_rows()` · `_column_info()` · `_describe_cells()` | [Header](../silver/parser/legal_tables.py#L109) · [Cột](../silver/parser/legal_tables.py#L122) · [Mô tả ô](../silver/parser/legal_tables.py#L140) | Xác định header, gom nhãn cột, đơn vị, nhóm và nhãn hàng. |

## 4. Data Flow

| Function | Input | Output | Transformation |
| --- | --- | --- | --- |
| `extract_legal_tables()` | `parsed`, `structure` của cùng document | Dict kết quả | Ghép source với owner rồi trích source có `role = data`. |
| `_rows()` | Dict bảng và path | Iterator `(row, path, section_tag)` | Lấy hàng trực tiếp hoặc trong `table_section`; giữ thứ tự DOM. |
| `_place_cells()` | Danh sách hàng | `placed`, `nested`, `width` | Gán tọa độ cho từng ô gốc, xử lý span và tìm bảng lồng. |
| `_header_rows()` | Hàng và các ô đã đặt | List chỉ số hàng header | Ưu tiên `thead`, tiếp đến rowspan đầu bảng hoặc dấu hiệu `th`/chữ header. |
| `_caption_unit()` · `_column_info()` | Block bảng, text trước bảng, ô header | Metadata bảng và list cột | Lấy caption, đơn vị toàn bảng hoặc đơn vị trong tiêu đề cột. |
| `_describe_cells()` | Ô, cột, chỉ số header | Cập nhật các dict ô | Gắn role, group, label, header và đơn vị vào các ô thích hợp. |
| `_extract()` | Bảng, vị trí, owner, context và warnings | Iterator dict bảng | Trả bảng cha rồi đệ quy bảng con, gắn tham chiếu ô cha. |

### Quy tắc trích xuất

1. **Nguồn và owner** · Gom `sources` từ `structure.components` và `structure.nodes`, sắp theo `block`, `child_path`, `line`, `segment`. Khi owner thay đổi, code xóa context chữ trước đó. Chỉ source có `role = data` được đưa vào `_extract()`. Ref trỏ tới block cấp ngoài và có thể đi sâu theo `child_path`.
2. **Caption và đơn vị** · Ưu tiên chữ của `table_caption` đầu tiên có nội dung. Nếu thiếu caption, xét tối đa hai dòng chữ kề trước đã thu thập trong cùng owner, từ gần đến xa. Dòng `Đơn vị: ...` hoặc `Đơn vị tính: ...` cung cấp đơn vị. Caption ứng viên dài tối đa 250 ký tự, không kết thúc bằng dấu chấm, trừ dòng bắt đầu dạng `Bảng <số>.` hoặc `Bảng <số>:`. `caption_source` và `unit_source` là order block nguồn.
3. **Tọa độ ô** · `row` và `col` bắt đầu từ 0. Mỗi ô DOM được ghi một lần, kèm `rowspan`, `colspan`. Code theo dõi cột đang bị chiếm bởi rowspan để đặt ô sau. Span sai định dạng hoặc không dương trở thành 1. Rowspan được giới hạn bằng số hàng còn lại và colspan tối đa 1000.
4. **Header** · Nếu có hàng thuộc `thead`, dùng các hàng đó. Nếu không, xét rowspan lớn nhất của hàng đầu có từ 2 đến 4 hàng và nhỏ hơn tổng hàng. Nếu không, xét ô `th` hoặc chữ đầu hàng khớp `_HEADER`. Khi không nhận diện được, `header_rows = []` và thêm warning `AMBIGUOUS_HEADER`.
5. **Cột và ô** · Mỗi cột có `column_headers`, `unit`, `unit_source`. Header có đơn vị trong ngoặc khớp regex đơn vị sẽ ghi đè đơn vị toàn bảng cho cột đó. Ô header có `role = header`. Dòng có một ô có chữ trải đủ rộng được gắn `group_row`, còn ô dữ liệu có `role = data`, `row_group`, `row_label`, `column_headers`, `unit`, `unit_source`. Nhãn hàng xét cột đầu tiên không phải cột số thứ tự và được duy trì trong phạm vi rowspan.
6. **Bảng lồng** · Nội dung text của ô cha bỏ qua nội dung bảng con. Bảng lồng được trích riêng và bổ sung `parent_table_block`, `parent_table_path`, `parent_cell = [row, col]`, dùng cùng owner của bảng cha. Caption/đơn vị của bảng lồng dựa vào caption của nó và tối đa hai text block liên tiếp gần trước trong cây con.

### Key đầu ra

- **Kết quả** · `table_version`, `parser_version`, `structure_version`, `status`, `tables`, `warnings`. `status = extracted` cả khi không tìm thấy bảng. Khi `parsed.status != parsed`, trạng thái là `failed` và có `error_code` từ parsed.
- **Mỗi bảng** · `component_id`, `owner_node_id`, `caption`, `caption_source`, `unit`, `unit_source`, `table_block`, `child_path`, `dom_path`, `header_rows`, `header_row_count`, `columns`, `cells`. Bảng lồng thêm `parent_table_block`, `parent_table_path`, `parent_cell`.
- **Mỗi cột** · `col`, `column_headers`, `unit`, `unit_source`.
- **Mỗi ô** · `row`, `col`, `rowspan`, `colspan`, `dom_path`, `tag`, `text`, `role`. Với ô không thuộc header, thêm `row_group`, `row_label`, `column_headers`, `unit`, `unit_source`.
- **Warning không rõ header** · `code = AMBIGUOUS_HEADER`, `block`, `child_path`, `dom_path`. Warning từ structure được sao chép trước rồi thêm warning mới.

### Example Data

Ví dụ chạy ba module liên tiếp.

```python
from silver.parser.html_blocks import parse_html_blocks
from silver.parser.legal_structure import build_legal_structure
from silver.parser.legal_tables import extract_legal_tables

html = ('<p>Điều 1. Phí</p><p>Bảng 1. Lệ phí.</p><p>Đơn vị: đồng</p>'
        '<table><thead><tr><th>Hồ sơ</th><th>Mức phí</th></tr></thead>'
        '<tr><td>A</td><td>100</td></tr></table>')
parsed = parse_html_blocks(html)
structure = build_legal_structure(parsed)
result = extract_legal_tables(parsed, structure)
```

Kết quả thực tế của ví dụ trên.

```json
{
  "table_version": "legal-tables-v1",
  "parser_version": "legal-html-blocks-v2",
  "structure_version": "legal-structure-v1",
  "status": "extracted",
  "tables": [
    {
      "component_id": "c1",
      "owner_node_id": "c1:n1",
      "caption": "Bảng 1. Lệ phí.",
      "caption_source": 2,
      "unit": "đồng",
      "unit_source": 3,
      "table_block": 4,
      "child_path": [],
      "dom_path": "/html/body/table",
      "header_rows": [
        0
      ],
      "header_row_count": 1,
      "columns": [
        {
          "col": 0,
          "column_headers": [
            "Hồ sơ"
          ],
          "unit": "đồng",
          "unit_source": 3
        },
        {
          "col": 1,
          "column_headers": [
            "Mức phí"
          ],
          "unit": "đồng",
          "unit_source": 3
        }
      ],
      "cells": [
        {
          "row": 0,
          "col": 0,
          "rowspan": 1,
          "colspan": 1,
          "dom_path": "/html/body/table/thead/tr/th[1]",
          "tag": "th",
          "text": "Hồ sơ",
          "role": "header"
        },
        {
          "row": 0,
          "col": 1,
          "rowspan": 1,
          "colspan": 1,
          "dom_path": "/html/body/table/thead/tr/th[2]",
          "tag": "th",
          "text": "Mức phí",
          "role": "header"
        },
        {
          "row": 1,
          "col": 0,
          "rowspan": 1,
          "colspan": 1,
          "dom_path": "/html/body/table/tr/td[1]",
          "tag": "td",
          "text": "A",
          "role": "data",
          "row_group": null,
          "row_label": "A",
          "column_headers": [
            "Hồ sơ"
          ],
          "unit": "đồng",
          "unit_source": 3
        },
        {
          "row": 1,
          "col": 1,
          "rowspan": 1,
          "colspan": 1,
          "dom_path": "/html/body/table/tr/td[2]",
          "tag": "td",
          "text": "100",
          "role": "data",
          "row_group": null,
          "row_label": "A",
          "column_headers": [
            "Mức phí"
          ],
          "unit": "đồng",
          "unit_source": 3
        }
      ]
    }
  ],
  "warnings": []
}
```

## 6. Error Handling

```mermaid
flowchart TD
    A["Nhận parsed và structure"] --> B{"parsed.status là parsed?"}
    B -->|Không| C["Trả failed và error_code từ parsed"]
    B -->|Có| D["Duyệt source có role data"]
    D --> E{"Nhận diện được header?"}
    E -->|Không| F["Thêm AMBIGUOUS_HEADER và tiếp tục"]
    E -->|Có| G["Gắn header cho cột và ô"]
    F --> H["Trích bảng và bảng lồng"]
    G --> H
    H --> I["Trả extracted, tables và warnings"]
    D -->|Không có bảng data| I
    A -->|Key thiếu, path sai hoặc input sai dạng| J["Ngoại lệ truyền về bên gọi"]
```

Span sai được `_span()` điều chỉnh thành 1 hoặc giới hạn theo tham số. Hàm không có khối try/except tổng quát. Ví dụ input thiếu key, vị trí nguồn không hợp lệ hoặc cấu trúc lồng sai có thể gây ngoại lệ cho bên gọi. Khi `structure.status` là failed, code vẫn đọc warnings, components và nodes của structure, còn nhánh quyết định trả failed dựa vào `parsed.status`.
