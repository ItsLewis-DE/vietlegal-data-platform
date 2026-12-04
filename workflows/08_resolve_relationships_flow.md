# Workflow P2-05 · Resolve Relationships

## 1. Overview

- **Purpose** · Tra hai đầu của quan hệ có hướng `doc_id → other_doc_id` trong danh mục tài liệu của cùng execution. Giữ nguyên nhãn `relationship`, ghi trạng thái từng đầu và cách ly các dòng có trường bắt buộc rỗng.
- **Trigger** · Task `resolve_relationships` nhận pointer khi `reconcile_documents` thành công trong DAG `bronze_to_silver`. Trạng thái task upstream của Airflow quyết định việc chạy tiếp. [DAG](../orchestration/dags/bronze_to_silver.py#L100)
- **Entry Point** · Airflow gọi `run_resolve_relationships(pointer, environment)`. Container chạy `orchestration/jobs/resolve_relationships.py` với `--request-ref`, `--execution-id` và `--stage-attempt-id`. [Điều phối](../orchestration/pipeline.py#L849) · [Entrypoint](../orchestration/jobs/resolve_relationships.py#L15)
- **Input** · Pointer của task trước
- **Output** · Các đường dẫn dưới đây dùng bucket mặc định. `<relationships_attempt_id>` là UUID của lượt P2-05. Spark tự đặt tên từng file `part-*.parquet`.

  | Đường dẫn | Nội dung và thời điểm ghi |
  | --- | --- |
  | `s3://silver/builds/<silver_build_id>/executions/<execution_id>/resolve-relationships/<relationships_attempt_id>/relationships/part-*.parquet` | Quan hệ có đủ trường và trạng thái của hai đầu. |
  | `s3://silver/builds/<silver_build_id>/executions/<execution_id>/resolve-relationships/<relationships_attempt_id>/quarantine/part-*.parquet` | Quan hệ có trường bắt buộc rỗng, kèm lý do cách ly. |
  | `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/request.json` | Airflow ghi yêu cầu chạy của lượt. |
  | `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/container.json` | Docker adapter ghi định danh container. |
  | `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/container-result.json` | Docker adapter ghi trạng thái cuối và mã thoát. |
  | `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/report.json` | Spark ghi danh sách Parquet và số liệu sau khi xử lý thành công. |
  | `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/completion.json` | Airflow ghi checkpoint sau khi xác minh kết quả. |
  | `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/failure.json` | Spark cố ghi khi bắt được lỗi trong khối xử lý job. |
  | `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/attempt-failure.json` | Airflow ghi khi xác minh được container thất bại và xử lý được hồ sơ lỗi. |

  Đây là task cuối trong DAG hiện tại. Khi thành công, Airflow ghi lượt `RESOLVE_RELATIONSHIPS` là `SUCCEEDED` trong `catalog.stage_attempts` và trả pointer có `pipeline_status = RESOLVE_RELATIONSHIPS_COMPLETE`. Build và execution vẫn ở `RUNNING`. [Ghi Parquet](../silver/jobs/resolve_relationships.py#L114) · [Tạo request](../orchestration/pipeline.py#L875) · [Hồ sơ Docker](../orchestration/spark_adapter.py#L136) · [Report và lỗi Spark](../orchestration/jobs/resolve_relationships.py#L53) · [Checkpoint](../silver/relationship_report.py#L185) · [Lỗi lượt](../orchestration/pipeline.py#L670) · [Kết thúc lượt](../orchestration/pipeline.py#L894) · [Chuỗi task](../orchestration/dags/bronze_to_silver.py#L111)

## 2. Execution Flow

```mermaid
flowchart TD
    A["Airflow nhận pointer từ reconcile_documents"] --> B["Đọc context và xác minh build request"]
    B --> C{"Lượt P2-05 trước đã thất bại cuối?"}
    C -->|Có| F["Xác minh prefix, ghi thất bại của build và execution"]
    C -->|Chưa| D["Đối chiếu lượt LINEAGE và RECONCILE trong PostgreSQL"]
    D --> E["Đọc hai checkpoint, chọn bốn bộ Parquet"]
    E --> G["Lấy lượt hiện có hoặc cấp lượt mới, xác minh request.json"]
    G --> H{"Lượt đã SUCCEEDED?"}
    H -->|Có| I["Xác minh completion.json theo catalog"]
    H -->|Chưa| J["Gắn request vào catalog và chạy hoặc theo dõi Docker"]
    J -->|Container mới| K["Spark xác minh checkpoint, code, phiên bản và Parquet"]
    K --> L["Gom dòng theo locator, xây danh mục và tra hai đầu"]
    L --> M["Ghi và đọc lại hai bộ Parquet, kiểm tra số lần xuất hiện, ghi report"]
    M --> N{"Docker exited với mã 0?"}
    J -->|Có kết quả đã lưu| N
    N -->|Không| O["Ghi lỗi lượt và xét retry"]
    N -->|Có| P["Xác minh report và Parquet, ghi completion.json"]
    P --> Q["Đánh dấu lượt SUCCEEDED trong catalog"]
    I --> R["Trả RESOLVE_RELATIONSHIPS_COMPLETE"]
    Q --> R
```

## 3. Execution Trace

| Step | Function | File path | Responsibility |
| --- | --- | --- | --- |
| 01 | `resolve_relationships()` · `run_resolve_relationships()` | [DAG](../orchestration/dags/bronze_to_silver.py#L102) · [pipeline.py](../orchestration/pipeline.py#L849) | Đọc context, build request và kiểm tra lượt P2-05 trước đó. |
| 02 | `_completed_upstream()` · `load_inputs()` · `read_checkpoint()` | [pipeline.py](../orchestration/pipeline.py#L747) · [relationship_report.py](../silver/relationship_report.py#L84) · [reconcile_report.py](../silver/reconcile_report.py#L73) | Đối chiếu UUID, ref và hash của hai lượt thành công. Đọc checkpoint và lấy bốn hồ sơ Parquet. |
| 03 | `get_or_start_attempt()` · `load_request()` | [stage_attempts.py](../silver/stage_attempts.py#L44) · [relationship_report.py](../silver/relationship_report.py#L97) | Chọn lượt, gắn prefix riêng và kiểm tra request đã lưu với request dựng lại. |
| 04 | `run_relationships_container()` · `_run_stage_container()` | [spark_adapter.py](../orchestration/spark_adapter.py#L57) | Tạo hoặc nhận lại container theo lượt, hoặc đọc kết quả Docker đã lưu. |
| 05 | `main()` · `_read_dataset()` | [Spark entry point](../orchestration/jobs/resolve_relationships.py#L15) · [Đọc Parquet](../silver/jobs/resolve_relationships.py#L84) | Đối chiếu đầu vào với checkpoint, kiểm tra hash code, phiên bản Spark, số byte, SHA-256 và schema Parquet. |
| 06 | `resolve_relationships()` · `_group_source_rows()` · `_catalog()` · `_resolve_endpoints()` | [Spark job](../silver/jobs/resolve_relationships.py#L20) | Đếm theo locator, kiểm tra danh mục, ghi trạng thái hai đầu và cách ly dòng có trường rỗng. Đọc lại Parquet và tổng hợp số liệu. |
| 07 | `publish_completion()` hoặc `load_completion()` | [Ghi checkpoint](../silver/relationship_report.py#L170) · [Dùng lại checkpoint](../silver/relationship_report.py#L195) | Lượt mới xác minh Docker, report và Parquet trước khi ghi checkpoint. Lượt đã thành công xác minh vị trí, hash và định danh của checkpoint đã lưu. |

## 4. Data Flow

### Bốn bộ Parquet đầu vào

Các đường dẫn trong bảng nối sau `s3://silver/builds/<silver_build_id>/executions/<execution_id>/`. Spark đọc các file được liệt kê trong `inputs.*.files`. [Đường dẫn chuẩn](../silver/relationship_report.py#L72) · [Đọc file](../silver/jobs/resolve_relationships.py#L84)

| Key trong `request.inputs` | Nguồn trong `completion.json` | Đường dẫn tương đối | Dữ liệu sử dụng |
| --- | --- | --- | --- |
| `relationships` | LINEAGE · `outputs.relationships.rows` | `lineage/<lineage_attempt_id>/rows/relationships/` | `doc_id`, `other_doc_id`, `relationship`, `source_locator`. |
| `occurrences` | LINEAGE · `outputs.relationships.occurrences` | `lineage/<lineage_attempt_id>/occurrences/relationships/` | `source_locator`, `occurrence_count` để đối chiếu từng locator sau khi ghi. |
| `documents` | RECONCILE · `outputs.documents` | `reconcile-documents/<reconcile_attempt_id>/documents/` | Lấy `id` của tài liệu đã đối soát để tạo trạng thái `resolved`. |
| `source_dispositions` | RECONCILE · `outputs.source_dispositions` | `reconcile-documents/<reconcile_attempt_id>/source_dispositions/` | Lấy `id` có `config = metadata` và `reason = METADATA_CONFLICT` để tạo trạng thái bị chặn. |

### Quy tắc xử lý

`_group_source_rows()` gom theo cả ba trường gốc và `source_locator`, rồi đếm `occurrence_count`. Hai dòng giống nhau cùng locator thành một dòng đếm hai. Hai locator khác nhau được giữ thành hai dòng. Spark giữ nguyên chuỗi và so khớp ID chính xác. [Gom dòng nguồn](../silver/jobs/resolve_relationships.py#L20) · [Tra hai đầu](../silver/jobs/resolve_relationships.py#L72)

| Trường hợp | Đầu ra |
| --- | --- |
| Cả `doc_id`, `other_doc_id`, `relationship` có nội dung | Ghi vào `relationships`. Tra từng đầu độc lập trong danh mục. |
| ID có trong `documents` | Đầu đó có trạng thái `resolved` và `*_catalog_id` bằng ID gốc. |
| ID nằm trong nhóm metadata xung đột | Đầu đó có trạng thái `blocked_by_metadata_conflict` và `*_catalog_id = null`. Quan hệ vẫn nằm trong `relationships`. |
| ID vắng trong cả hai nhóm của danh mục | Đầu đó có trạng thái `outside_catalog` và `*_catalog_id = null`. Quan hệ vẫn nằm trong `relationships`. |
| Một trường là `null`, chuỗi rỗng hoặc chỉ có khoảng trắng | Ghi vào `quarantine`. Lấy lỗi đầu tiên theo thứ tự `doc_id`, `other_doc_id`, `relationship`. |

`reason` ghép tiền tố `DOC_ID_`, `OTHER_DOC_ID_` hoặc `RELATIONSHIP_` với hậu tố `MISSING`, `EMPTY` hoặc `WHITESPACE_ONLY`. Mỗi ID trong danh mục phải hợp lệ và xuất hiện đúng một lần. `target_sample_status` có giá trị `not_evaluated` theo cấu hình hiện tại. [Phân loại trường rỗng](../silver/normalize.py#L37) · [Danh mục](../silver/jobs/resolve_relationships.py#L53) · [Cấu hình](../silver/relationship_report.py#L40)

### Hai bộ Parquet đầu ra

Prefix mỗi lượt là `s3://silver/builds/<silver_build_id>/executions/<execution_id>/resolve-relationships/<relationships_attempt_id>/`. [Dựng prefix](../orchestration/pipeline.py#L879) · [Ghi và đọc lại Parquet](../silver/jobs/resolve_relationships.py#L114)

| Thư mục dưới prefix | Các cột |
| --- | --- |
| `relationships/` | `doc_id`, `other_doc_id`, `relationship`, `source_locator`, `occurrence_count`, `source_catalog_id`, `target_catalog_id`, `source_resolution`, `target_resolution`, `target_sample_status`. |
| `quarantine/` | `doc_id`, `other_doc_id`, `relationship`, `source_locator`, `occurrence_count`, `reason`. |

`source_locator` giữ `object_ref`, `object_sha256`, `source_path`, `config`, `split`, `snapshot_id`, `bronze_run_id`, `source_id`, `source_keys`, `row_hash`, `row_hash_version`. Với quan hệ, `source_id` là `null` và `source_keys` chứa `doc_id`, `other_doc_id`, `relationship`. [Tạo locator](../silver/lineage.py#L96)

Spark đọc lại hai thư mục vừa ghi. `dataset_evidence()` liệt kê file Parquet của từng thư mục và ghi kích thước, SHA-256, schema, số dòng đã gom. Spark so dữ liệu gốc sau phân loại với hai bộ đọc lại, rồi so tổng `occurrence_count` theo từng locator với LINEAGE. Vì vậy `outputs.*.row_count` đếm số dòng Parquet sau gom, còn `occurrence_counts` đếm số lần xuất hiện của dòng nguồn. [Thu thập hồ sơ](../silver/jobs/lineage.py#L15) · [Kiểm tra sau ghi](../silver/jobs/resolve_relationships.py#L120)

### Đường dẫn và key của các hồ sơ JSON

Bảy tên file dưới đây nối sau `s3://ops/silver-resolve-relationships/<silver_build_id>/<execution_id>/<relationships_attempt_id>/`. Hai file lỗi được ghi theo nhánh xử lý lỗi. [Prefix hồ sơ](../silver/relationship_report.py#L63)

#### `request.json`

- **Key cấp ngoài** · `record_version`, `stage`, `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `silver_bucket`, `code`, `build_request_ref`, `build_request_sha256`, `upstream`, `config`, `inputs`, `stage_attempt_id`, `attempt_no`, `output_key`, `data_output_prefix`. [Tạo request](../orchestration/pipeline.py#L862)
- **`upstream`** · `lineage`, `reconcile`. Mỗi mục có `stage_attempt_id`, `request_ref`, `request_sha256`, `checkpoint_ref`, `checkpoint_sha256`. [Đối chiếu catalog](../orchestration/pipeline.py#L747)
- **`inputs`** · `relationships`, `occurrences`, `documents`, `source_dispositions`. Mỗi bộ có `prefix`, `row_count`, `schema`, `schema_sha256`, `files`. Mỗi mục trong `files[]` có `ref`, `size_bytes`, `sha256`. `schema` có `type`, `fields`. Mỗi mục trong `fields[]` có `name`, `type`, `nullable`, `metadata`. [Chọn dữ liệu](../silver/relationship_report.py#L84) · [Hồ sơ Parquet](../silver/jobs/lineage.py#L15)
- **`code`** · `profile`, `profile_errors`, `report_io`, `entrypoint`, `lineage`, `lineage_job`, `lineage_io`, `lineage_entrypoint`, `normalize`, `normalize_job`, `normalize_io`, `normalize_entrypoint`, `reconcile_checks`, `reconcile_job`, `reconcile_io`, `reconcile_entrypoint`, `relationships_job`, `relationships_io`, `relationships_entrypoint`, `spark_adapter`, `spark_defaults`, `identity`, `catalog`, `stage_catalog`, `lookup`, `orchestration`. Mỗi mục có `path`, `sha256`. Entrypoint P2-05 đối chiếu ba file `relationships_*` trong container. [Danh sách code](../orchestration/pipeline.py#L199) · [Ba file P2-05](../silver/relationship_report.py#L22) · [Kiểm tra hash](../orchestration/jobs/resolve_relationships.py#L35)
- **`config`** · `stage`, `version`, `direction`, `endpoint_matching`, `preserve_raw_label`, `occurrence_check`, `target_sample_status`. Request dùng `stage = P2-05_RESOLVE_RELATIONSHIPS`. Catalog, report, failure và completion dùng `RESOLVE_RELATIONSHIPS` cho stage của lượt. [Cấu hình và định danh](../silver/relationship_report.py#L15) · [Định danh report](../silver/relationship_report.py#L129)

#### `container.json` và `container-result.json`

- **`container.json`** · `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`.
- **`container-result.json`** · Toàn bộ các key của `container.json` cùng `container_state`, `exit_code`. [Định danh Docker](../silver/profile_report.py#L81) · [Ghi hồ sơ](../orchestration/spark_adapter.py#L136)

#### `report.json`

- **Key cấp ngoài** · `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `build_request_ref`, `build_request_sha256`, `stage_attempt_id`, `attempt_no`, `upstream`, `stage`, `request_sha256`, `status`, `config`, `outputs`, `occurrence_counts`, `source_resolution_counts`, `target_resolution_counts`, `unresolved_target_distinct_counts`, `quarantine_reason_counts`, `relationship_label_counts`. [Ghi report](../orchestration/jobs/resolve_relationships.py#L53)
- **`upstream`, `config`** · Cùng cấu trúc như trong request. **`outputs`** · `relationships`, `quarantine`, mỗi mục theo cấu trúc hồ sơ Parquet trong `inputs`.
- **`occurrence_counts`** · `relationships`, `quarantine`, mỗi mục là tổng `occurrence_count`. Hai map **`source_resolution_counts`**, **`target_resolution_counts`** đếm số lần xuất hiện theo trạng thái của từng đầu.
- **`unresolved_target_distinct_counts`** · Số `other_doc_id` khác nhau theo trạng thái đích `blocked_by_metadata_conflict` hoặc `outside_catalog`. **`quarantine_reason_counts`** đếm số lần xuất hiện theo `reason`. **`relationship_label_counts`** đếm số lần xuất hiện theo nhãn gốc. Các map theo nhóm có key tương ứng với nhóm phát sinh. [Tổng hợp số liệu](../silver/jobs/resolve_relationships.py#L129)

#### `completion.json`

- **Key cấp ngoài** · `record_version`, `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `build_request_ref`, `build_request_sha256`, `stage_attempt_id`, `attempt_no`, `upstream`, `stage`, `request_sha256`, `config`, `status`, `request_ref`, `container_id`, `exit_code`, `container_result_ref`, `container_result_sha256`, `report_ref`, `report_sha256`, `outputs`.
- **`upstream`, `config`, `outputs`** · Cùng cấu trúc như trong report. Airflow ghi checkpoint sau khi xác minh Docker, đối chiếu report với request, kiểm tra hash và kích thước Parquet, và đối chiếu các tổng đếm. [Xác minh và ghi checkpoint](../silver/relationship_report.py#L144)

#### `failure.json` và `attempt-failure.json`

- **`failure.json`** · `silver_build_id`, `execution_id`, `snapshot_id`, `input_fingerprint`, `spark_image`, `spark_version`, `build_request_ref`, `build_request_sha256`, `stage_attempt_id`, `attempt_no`, `upstream`, `stage`, `request_sha256`, `status`, `error_code`, `retryable`, `exception_type`. Spark cố ghi khi bắt được lỗi trong khối xử lý job. [Ghi lỗi Spark](../orchestration/jobs/resolve_relationships.py#L57)
- **`attempt-failure.json`** · `record_version`, `silver_build_id`, `execution_id`, `stage_attempt_id`, `request_ref`, `request_sha256`, `container_name`, `image`, `command`, `container_id`, `container_state`, `exit_code`, `container_result_ref`, `container_result_sha256`, `job_failure_ref`, `job_failure_sha256`, `error_code`, `retryable`. Airflow ghi sau khi xác minh Docker thất bại. Hai key `job_failure_*` nhận `null` khi thiếu `failure.json`. Catalog lưu ref của file này vào `error_ref`. [Ghi lỗi lượt](../orchestration/pipeline.py#L652)

### Pointer trả về

| Key | Thay đổi so với pointer từ RECONCILE |
| --- | --- |
| `reconcile_stage_attempt_id` | Thêm để giữ ID lượt RECONCILE trước khi gán lại `stage_attempt_id`. |
| `stage_attempt_id`, `attempt_no` | Gán sang UUID và số thứ tự lượt P2-05. |
| `spark_image` | Gán lại từ build request. |
| `relationships_request_ref`, `relationships_request_sha256` | Thêm ref và SHA-256 của `request.json`. |
| `relationships_completion_ref`, `relationships_completion_sha256` | Thêm ref và SHA-256 của `completion.json` trong catalog. |
| `relationships_status` | Thêm giá trị `SUCCEEDED`. |
| `pipeline_status` | Cập nhật sang `RESOLVE_RELATIONSHIPS_COMPLETE`. |

Các trường còn lại được sao chép từ pointer RECONCILE. Đọc `relationships_completion_ref → outputs` để lấy danh sách file của hai bộ Parquet. [Tạo và trả pointer](../orchestration/pipeline.py#L889) · [Ghi outputs vào checkpoint](../silver/relationship_report.py#L185)

### Example Data

#### DataFrame `relationships`

| `doc_id` | `other_doc_id` | `relationship` | `source_locator` | `occurrence_count` | `source_catalog_id` | `target_catalog_id` | `source_resolution` | `target_resolution` | `target_sample_status` |
| --- | --- | --- | --- | ---: | --- | --- | --- | --- | --- |
| `A` | `B` | `Căn cứ` | `L1` | 2 | `A` | `B` | `resolved` | `resolved` | `not_evaluated` |
| `A` | `X` | `Căn cứ` | `L2` | 1 | `A` | `null` | `resolved` | `outside_catalog` | `not_evaluated` |
| `C` | `B` | `Sửa đổi, bổ sung` | `L3` | 1 | `null` | `B` | `blocked_by_metadata_conflict` | `resolved` | `not_evaluated` |

#### DataFrame `quarantine`

| `doc_id` | `other_doc_id` | `relationship` | `source_locator` | `occurrence_count` | `reason` |
| --- | --- | --- | --- | ---: | --- |
| `A` | `null` | `Căn cứ` | `L4` | 1 | `OTHER_DOC_ID_MISSING` |

## 6. Error Handling

```mermaid
flowchart TD
    A["Airflow chạy resolve_relationships"] --> B["Đọc context và build request, kiểm tra lượt trước"]
    B -->|Lỗi đọc hoặc xác minh| R
    B -->|Lượt FAILED cuối, prefix hợp lệ| T
    B -->|Tiếp tục| C["Xác minh upstream và request, chọn lượt"]
    C -->|Lỗi hồ sơ, catalog hoặc request| R
    C -->|Đã SUCCEEDED| U["Xác minh checkpoint đã lưu"]
    U -->|Hợp lệ| S["Task thành công"]
    U -->|Lỗi| R
    C -->|Lượt RUNNING hoặc mới| D["Gắn request, lấy kết quả Docker"]
    D -->|Timeout, lỗi API hoặc kết quả chưa xác nhận| R
    D -->|Exited với mã 0| J["Kiểm tra report, Parquet, tổng đếm rồi ghi checkpoint"]
    J -->|Ghi và cập nhật catalog thành công| S
    J -->|Lỗi kiểm tra hoặc ghi| R
    D -->|Dead hoặc exited với mã khác 0| E{"failure.json"}
    E -->|Hợp lệ| F["Lấy error_code và tra nhóm lỗi có thể retry"]
    E -->|Thiếu, exited mã 75| G["RESOLVE_RELATIONSHIPS_TEMPORARY_IO_ERROR"]
    E -->|Thiếu, trạng thái khác| H["RESOLVE_RELATIONSHIPS_UNKNOWN_ERROR"]
    E -->|Sai định danh, sai nội dung hoặc lỗi đọc| R
    F --> I["Ghi attempt-failure.json và đánh dấu lượt FAILED"]
    G --> I
    H --> I
    I -->|Lỗi ghi| R
    I --> K{"Retryable và attempt_no dưới 3?"}
    K -->|Có| R
    K -->|Không| T["Đánh dấu build và execution FAILED"]
    T -->|Thành công| V["AirflowFailException dừng retry"]
    T -->|Lỗi ghi| R
    R{"Airflow còn retry?"} -->|Có| W["Chờ 30 giây rồi chạy lại task"]
    W --> A
    R -->|Hết| X["Task Airflow FAILED"]
```

- **Hai mức retry** · Airflow có hai lần retry sau lần chạy đầu, timeout 2 giờ 10 phút mỗi lần. Docker adapter đợi tối đa 2 giờ khi theo dõi container. Khi lượt còn `RUNNING`, retry theo cùng UUID và có thể dùng lại kết quả Docker đã lưu. Chỉ lượt đã ghi `FAILED`, có `retryable = true` và còn lượt mới được cấp UUID tiếp theo trong cùng execution. Nếu Airflow hết retry do lỗi điều phối hoặc xác minh, lượt có thể vẫn `RUNNING`. [Airflow](../orchestration/dags/bronze_to_silver.py#L100) · [Docker adapter](../orchestration/spark_adapter.py#L57) · [Catalog](../silver/stage_attempts.py#L44)
- **Lỗi có thể retry** · Các mã bắt đầu bằng `RESOLVE_RELATIONSHIPS_` với hậu tố `IO_TIMEOUT`, `CONNECTION_ERROR`, `STORAGE_THROTTLED`, `STORAGE_UNAVAILABLE`, `TEMPORARY_IO_ERROR`. Entrypoint trả exit code `75` khi đọc request gặp lỗi tạm thời, hoặc khi lỗi gốc và lỗi ghi `failure.json` đều tạm thời. [Phân loại](../silver/relationship_report.py#L27) · [Xử lý trong Spark](../orchestration/jobs/resolve_relationships.py#L21)
- **Lỗi cuối** · Lượt `FAILED` có lỗi không retry được hoặc đã dùng đủ ba lượt. Với lỗi tạm thời đã hết lượt, mã ghi lên build và execution là `RESOLVE_RELATIONSHIPS_ATTEMPT_BUDGET_EXHAUSTED`. Khi chạy lại sau khi đã ghi lỗi lượt, code kiểm tra prefix rồi đi tiếp nhánh kết thúc build và execution. [Kết thúc execution](../orchestration/pipeline.py#L838) · [Cập nhật catalog](../silver/builds.py#L237)
