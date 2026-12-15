# Workflow · Parse Document · P3-04

## 1. Overview

- **Purpose** · Từ một dòng `documents`, tạo bản ghi cho build hiện tại và gắn vị trí vào kết quả parse. Ví dụ, từ ô có giá trị `100` có thể tìm lại đúng chữ `100` trong văn bản, kể cả khi số đó xuất hiện nhiều lần.
- **Trigger** · Bên gọi truyền một dòng đã [đối soát ở P2-04](07_reconcile_documents_flow.md). Trong [P3-05](14_parse_documents_flow.md), Spark gọi hàm này cho từng dòng trong partition.
- **Entry Point** · Bên gọi chuẩn bị `parser_spec = make_parser_spec()` rồi gọi [`parse_document(document, context, parser_spec)`](../silver/parser/artifacts.py#L67) cho từng văn bản.
- **Input** · `document` chứa ID, HTML, trạng thái ghép và hai locator nguồn. `context` cho biết nguồn, build và snapshot. `parser_spec` mô tả phiên bản parser đang chạy.
- **Output** · Một dict có hai key. `build_document` ghi nhận kết quả xử lý của dòng này. `parse_artifact` chứa nội dung đã phân tích khi thành công, còn lại là `None`. Hàm trả dữ liệu trong bộ nhớ, chưa đọc hoặc ghi Parquet, MinIO hay PostgreSQL.
- **Related modules** · [HTML blocks](10_html_blocks_flow.md) → [Cấu trúc pháp lý](11_legal_structure_flow.md) → [Bảng](12_legal_tables_flow.md) · [Định danh](../silver/identity.py#L35) · [Đóng gói kết quả](../silver/parser/artifacts.py#L50) · [Vị trí ký tự](../silver/parser/spans.py#L17).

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
    K --> M["Trả build_document và parse_artifact cùng parse_artifact_id"]
```

### Các key đầu ra

| Đối tượng | Key |
| --- | --- |
| `build_document` | `silver_build_id`, `snapshot_id`, `document_key`, `document_version_id`, `content_status`, `metadata_locator`, `content_locator`, `parse_artifact_id`, `parse_status`, `error_code` |
| `parse_artifact` khi thành công | `document_key`, `parse_artifact_id`, `html_hash`, `pipeline_version`, `parser_spec_hash`, `status`, `structure_status`, `parser_version`, `structure_version`, `table_version`, `span_version`, `normalized_text`, `blocks`, `components`, `nodes`, `mentions`, `tables`, `warnings` |
| Vị trí trong artifact | Block, component, node, từng ref trong `sources`, mention, bảng và ô có `source_spans` là danh sách các cặp `start`, `end`. |
| Liên kết trong artifact | Node giữ `id` và `parent_id`. Cha có thể là component hoặc node. Mention dùng `source_node_id` và bảng dùng `owner_node_id` để tham chiếu ID cục bộ của node. |

<details>
<summary>Xem toàn bộ JSON trả về, gồm cả blocks, nodes, mentions và tables</summary>

```json
{
  "build_document": {
    "silver_build_id": "B1",
    "snapshot_id": "S1",
    "document_key": "repo:00123",
    "document_version_id": "83830a188dfe8b0606c1a97f48f2b107bc59f04de2443a0089c25d048bd610f0",
    "content_status": "matched",
    "metadata_locator": {"row_hash": "M1", "row_hash_version": "v1"},
    "content_locator": {"row_hash": "C1", "row_hash_version": "v1"},
    "parse_artifact_id": "d62b5df57d09e981a9e914aab89937bcd0e9b342990f743ff34cd7032e868f71",
    "parse_status": "parsed",
    "error_code": null
  },
  "parse_artifact": {
    "document_key": "repo:00123",
    "parse_artifact_id": "d62b5df57d09e981a9e914aab89937bcd0e9b342990f743ff34cd7032e868f71",
    "html_hash": "6fc648e5a3a7bb3b0a0c23142776b56c36303e7caaf4eef7b560e17874b32475",
    "pipeline_version": "1.0.0",
    "parser_spec_hash": "3f59133c408c6f05dc05ce76ef6d6fd1f35db58da9111769ce652a0be1312bb9",
    "status": "parsed",
    "structure_status": "structured",
    "parser_version": "legal-html-blocks-v2",
    "structure_version": "legal-structure-v2",
    "table_version": "legal-tables-v2",
    "span_version": "legal-spans-v1",
    "normalized_text": "Điều 1. Theo Điều 5.\nPhí\n100",
    "blocks": [
      {
        "order": 1,
        "type": "paragraph",
        "tag": "p",
        "dom_path": "/html/body/p",
        "text": "Điều 1. Theo Điều 5.",
        "source_spans": [{"start": 0, "end": 20}]
      },
      {
        "order": 2,
        "type": "table",
        "tag": "table",
        "dom_path": "/html/body/table",
        "attributes": {},
        "blocks": [
          {
            "type": "table_row",
            "tag": "tr",
            "dom_path": "/html/body/table/tr[1]",
            "attributes": {},
            "blocks": [
              {
                "type": "table_cell",
                "tag": "th",
                "dom_path": "/html/body/table/tr[1]/th",
                "attributes": {},
                "blocks": [
                  {
                    "type": "paragraph",
                    "tag": "th",
                    "dom_path": "/html/body/table/tr[1]/th",
                    "text": "Phí",
                    "source_spans": [{"start": 21, "end": 24}]
                  }
                ],
                "source_spans": [{"start": 21, "end": 24}]
              }
            ],
            "source_spans": [{"start": 21, "end": 24}]
          },
          {
            "type": "table_row",
            "tag": "tr",
            "dom_path": "/html/body/table/tr[2]",
            "attributes": {},
            "blocks": [
              {
                "type": "table_cell",
                "tag": "td",
                "dom_path": "/html/body/table/tr[2]/td",
                "attributes": {},
                "blocks": [
                  {
                    "type": "paragraph",
                    "tag": "td",
                    "dom_path": "/html/body/table/tr[2]/td",
                    "text": "100",
                    "source_spans": [{"start": 25, "end": 28}]
                  }
                ],
                "source_spans": [{"start": 25, "end": 28}]
              }
            ],
            "source_spans": [{"start": 25, "end": 28}]
          }
        ],
        "table_role": "data",
        "source_spans": [{"start": 21, "end": 28}]
      }
    ],
    "components": [
      {
        "id": "c1",
        "type": "document",
        "title": "",
        "sources": [],
        "source_spans": [{"start": 0, "end": 20}, {"start": 21, "end": 28}]
      }
    ],
    "nodes": [
      {
        "id": "c1:n1",
        "component_id": "c1",
        "parent_id": "c1",
        "type": "article",
        "label": "Điều 1",
        "block": 1,
        "dom_path": "/html/body/p",
        "line": 1,
        "sources": [
          {"block": 1, "dom_path": "/html/body/p", "line": 1, "source_spans": [{"start": 0, "end": 20}]},
          {
            "block": 2,
            "dom_path": "/html/body/table",
            "role": "data",
            "source_spans": [{"start": 21, "end": 28}]
          }
        ],
        "source_spans": [{"start": 0, "end": 20}, {"start": 21, "end": 28}]
      }
    ],
    "mentions": [
      {
        "id": "m1",
        "source_node_id": "c1:n1",
        "component_id": "c1",
        "block": 1,
        "dom_path": "/html/body/p",
        "line": 1,
        "text": "Điều 5",
        "match_start": 13,
        "match_end": 19,
        "article": "5",
        "clause": null,
        "point": null,
        "role": "reference",
        "source_spans": [{"start": 13, "end": 19}]
      }
    ],
    "tables": [
      {
        "component_id": "c1",
        "owner_node_id": "c1:n1",
        "caption": null,
        "caption_source": null,
        "unit": null,
        "unit_source": null,
        "table_block": 2,
        "child_path": [],
        "dom_path": "/html/body/table",
        "header_rows": [0],
        "header_row_count": 1,
        "columns": [{"col": 0, "column_headers": ["Phí"], "unit": null, "unit_source": null}],
        "cells": [
          {
            "row": 0,
            "col": 0,
            "rowspan": 1,
            "colspan": 1,
            "child_path": [0, 0],
            "dom_path": "/html/body/table/tr[1]/th",
            "tag": "th",
            "text": "Phí",
            "role": "header",
            "source_spans": [{"start": 21, "end": 24}]
          },
          {
            "row": 1,
            "col": 0,
            "rowspan": 1,
            "colspan": 1,
            "child_path": [1, 0],
            "dom_path": "/html/body/table/tr[2]/td",
            "tag": "td",
            "text": "100",
            "role": "data",
            "row_group": null,
            "row_label": "100",
            "column_headers": ["Phí"],
            "unit": null,
            "unit_source": null,
            "source_spans": [{"start": 25, "end": 28}]
          }
        ],
        "source_spans": [{"start": 21, "end": 28}]
      }
    ],
    "warnings": []
  }
}
```

</details>
