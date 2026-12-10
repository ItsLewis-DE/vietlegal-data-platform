# Workflow · Parse HTML Blocks

## 1. Overview

- **Purpose** · Chuyển HTML của một văn bản thành các block chữ, danh sách và bảng theo thứ tự DOM, giữ vị trí nguồn và nhận diện vai trò của một số bảng trình bày.
- **Trigger** · Bên gọi cung cấp chuỗi HTML của một document. Trong repo hiện tại, tìm kiếm chỗ gọi chỉ thấy định nghĩa hàm.
- **Entry Point** · `parse_html_blocks(html)` trong `silver/parser/html_blocks.py`. Phiên bản hiện tại là `legal-html-blocks-v2`.
- **Input** · Một chuỗi `str` chứa HTML. Đầu vào dự kiến đã được bên gọi chọn từ nội dung document.
- **Output** · Một dict với `parser_version`, `status`, `blocks`, `warnings`, cùng `error_code` ở nhánh thất bại. Có thể truyền dict này vào `build_legal_structure()` của [luồng cấu trúc pháp lý](11_legal_structure_flow.md).
- **Related modules** · `silver/parser/html_blocks.py`, `lxml.etree`, `lxml.html`, `re`, `unicodedata`. Hàm trả dữ liệu trong bộ nhớ. Việc đọc và ghi file thuộc bên gọi.

## 2. Execution Flow

```mermaid
flowchart TD
    A["Nhận HTML của một document"] --> B{"HTML có nội dung?"}
    B -->|Không| E["failed với EMPTY_HTML"]
    B -->|Có| C["lxml tạo DOM bằng UTF-8, recover và no_network"]
    C --> D["Kiểm tra lỗi fatal và ghi cảnh báo phục hồi"]
    D --> F["Tìm body rồi gọi _document_blocks"]
    F --> G["_blocks dùng _parts để duyệt chữ và element theo thứ tự"]
    G --> H["_take_text gom chữ, chuẩn hóa NFC, tạo paragraph hoặc heading"]
    G --> I["Đệ quy tạo danh sách, bảng, hàng và ô"]
    H --> J["Hoàn thành block, giữ thuộc tính và ô trống"]
    I --> J
    J --> K["Xét table_role của các bảng cấp ngoài"]
    K --> L{"Một bảng nội dung duy nhất thỏa _wraps_article?"}
    L -->|Có| M["Tháo bảng bao, xét bảng được đưa lên và ghép lại đúng vị trí"]
    L -->|Không| N["Giữ danh sách blocks đã tạo"]
    M --> O["Kiểm tra có block, đánh order từ 1 ở cấp ngoài"]
    N --> O
    O --> P["Trả dict parsed cùng warnings"]
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `parse_html_blocks()` | [Mã nguồn](../silver/parser/html_blocks.py#L173) | Kiểm tra chuỗi rỗng, parse DOM, ghi lỗi và warnings. |
| 02 | `_document_blocks()` · `_blocks()` | [Mã nguồn](../silver/parser/html_blocks.py#L153) · [Mã nguồn](../silver/parser/html_blocks.py#L76) | Điều phối tạo block và chuẩn bị phân loại bảng cấp ngoài. |
| 03 | `_parts()` | [Mã nguồn](../silver/parser/html_blocks.py#L41) | Yield chữ hoặc element ở ranh giới cấu trúc, đổi br thành xuống dòng, đi sâu qua các thẻ inline và bỏ vùng ẩn. |
| 04 | `_take_text()` | [Mã nguồn](../silver/parser/html_blocks.py#L56) | Gom pending thành chữ chuẩn hóa, xóa pending và trả list rỗng hoặc một text block. |
| 05 | `_unwrap_table()` | [Mã nguồn](../silver/parser/html_blocks.py#L68) | Đi xuyên caption, section, hàng và ô để lấy nội dung. Bảng lồng được yield nguyên block. |
| 06 | `_layout_rows()` · `_table_role()` | [Mã nguồn](../silver/parser/html_blocks.py#L105) · [Mã nguồn](../silver/parser/html_blocks.py#L119) | Lấy hàng có ô td và xét data, layout_header hoặc layout_footer. |
| 07 | `_wraps_article()` | [Mã nguồn](../silver/parser/html_blocks.py#L136) | Kiểm tra bảng một ô mỗi hàng có dấu hiệu đang bao nội dung văn bản. |
| 08 | `_document_blocks()` · `parse_html_blocks()` | [Mã nguồn](../silver/parser/html_blocks.py#L153) · [Mã nguồn](../silver/parser/html_blocks.py#L173) | Đưa nội dung khỏi bảng bao khi phù hợp, đánh số và trả kết quả. |

## 4. Data Flow

| Function | Input | Output | Transformation |
| --- | --- | --- | --- |
| `_parts()` | Một element lxml | Iterator gồm `str` hoặc element | Theo thứ tự element.text, child và child.tail. |
| `_take_text()` | Element và `pending: list[str]` | `[]` hoặc `[text_block]` | Chuẩn hóa khoảng trắng, giữ xuống dòng từ br, chuẩn hóa Unicode NFC. |
| `_blocks()` | Một element | `list[dict]` | Text block hoặc structure block có children. |
| `_layout_rows()` | Block bảng | List các hàng, mỗi hàng là list ô | Chấp nhận hàng trực tiếp và hàng trong tbody/tfoot. Gặp phần khác table_row, hàng rỗng hoặc ô khác td thì trả `[]`. |
| `_document_blocks()` | Body element | List block cấp ngoài | Gán vai trò bảng, có thể đưa nội dung từ bảng bao lên cấp ngoài. |
| `parse_html_blocks()` | HTML `str` | Dict kết quả | Thêm phiên bản, trạng thái, warnings và order. |

### Các key đầu ra

- **Kết quả cấp ngoài** · `parser_version`, `status`, `blocks`, `warnings`, cùng `error_code` nếu thất bại.
- **Text block** · `type`, `tag`, `dom_path`, `text`. `type` là `heading` cho h1–h6, còn lại là `paragraph`.
- **Structure block** · `type`, `tag`, `dom_path`, `attributes`, `blocks`. Các type gồm `list`, `list_item`, `table`, `table_caption`, `table_section`, `table_row`, `table_cell`.
- **Block bảng** · Thêm `table_role` thuộc `data`, `layout_header`, `layout_footer`. Bảng lồng khởi tạo là `data`. Vai trò được xét lại cho bảng cấp ngoài và bảng được đưa lên sau khi tháo bảng bao.
- **Block cấp ngoài** · Thêm `order` từ 1. Block con giữ thứ tự trong list `blocks`.
- **Thuộc tính được giữ** · ol có `start`, `reversed`, `type`; li có `value`; th có `rowspan`, `colspan`, `scope`, `headers`; td có `rowspan`, `colspan`, `headers`. Chỉ ghi thuộc tính có mặt trên element.
- **Warning HTML_RECOVERED** · `code`, `parser_codes`, là danh sách tên loại lỗi khác nhau trong error_log.

### Quy tắc bảng

`_table_role()` chỉ xét nhận diện header/footer với bảng lấy được từ 1 đến 4 hàng, mỗi hàng tối đa 3 ô td. Các trường hợp còn lại trả `data`. Nếu có bảng lồng hoặc chữ khớp mẫu Điều/Chương, hàm cũng trả `data`. Sau đó mới xét quốc hiệu/tiêu ngữ để gán `layout_header`, rồi dấu hiệu nơi nhận/chữ ký để gán `layout_footer`.

`_document_blocks()` dùng list `content` tạm bỏ qua header/footer để xét bảng bao. Chỉ tháo bảng bao nếu có đúng một block nội dung, block đó là bảng và `_wraps_article()` trả True. Kiểm tra này yêu cầu mỗi hàng đúng một ô td, rowspan/colspan mặc định hoặc bằng 1, ít nhất hai text block và có heading, dấu hiệu Điều/Chương hoặc bảng lồng. Các header/footer vẫn đi theo kết quả.

Bảng có token `detailcontent` trong class hoặc id được `_blocks()` unwrap trực tiếp. Trong kết quả unwrap, các lớp caption/section/hàng/ô của bảng bao được bỏ và block bảng lồng được giữ. Việc này diễn ra theo những điều kiện cụ thể trong code.

### Example Data

Ví dụ gọi hai hàm nối tiếp trong Python.

```python
from silver.parser.html_blocks import parse_html_blocks

html = '<h1>QUYẾT ĐỊNH</h1><p>Điều 1. Phạm vi áp dụng</p><p>1. Thực hiện theo Điều 2.</p>'
parsed = parse_html_blocks(html)
```

Kết quả thực thi của parser hiện tại.

```json
{
  "parser_version": "legal-html-blocks-v2",
  "status": "parsed",
  "blocks": [
    {
      "order": 1,
      "type": "heading",
      "tag": "h1",
      "dom_path": "/html/body/h1",
      "text": "QUYẾT ĐỊNH"
    },
    {
      "order": 2,
      "type": "paragraph",
      "tag": "p",
      "dom_path": "/html/body/p[1]",
      "text": "Điều 1. Phạm vi áp dụng"
    },
    {
      "order": 3,
      "type": "paragraph",
      "tag": "p",
      "dom_path": "/html/body/p[2]",
      "text": "1. Thực hiện theo Điều 2."
    }
  ],
  "warnings": []
}
```