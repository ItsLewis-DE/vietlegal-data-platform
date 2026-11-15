# P1-07 — Build, retry và reuse Silver

Ngày triển khai: 15/11/2026.

Báo cáo so sánh với **nội dung file ngay trước lượt triển khai P1-07 này**,
không so sánh với HEAD của Git. Workspace đã có các thay đổi từ những lượt trước;
việc bỏ `selection_hash`, chuyển sang UUID do caller cấp và thay đổi schema trước
đó không được tính lại là thay đổi của P1-07.

## 1. Phạm vi đã triển khai

- Gộp quyết định build/retry/reuse trong `BuildCatalog.start()`.
- Dùng `VERIFIED` của `download_ingestion()` và identity đã triển khai ở P1-06.
- Cho phép Bronze run mới dùng lại Silver build đã thành công nếu identity và
  fingerprint của chính build đó khớp, manifest/output được verifier chấp nhận.
- Không tra fingerprint giữa các build khác nhau cùng snapshot, theo yêu cầu
  cuối cùng của bạn. Transform khác tạo build mới mà không đối chiếu fingerprint
  với build của transform cũ.
- Giữ provenance của build đã thành công; lưu provenance của yêu cầu mới vào
  execution `REUSED`.
- Có giới hạn tổng số attempt transform và phân biệt gửi lại với retry thật.
- Không thêm `selection_hash`.

## 2. Danh sách file

| File | Thao tác | Nội dung |
|---|---|---|
| `silver/builds.py` | Sửa file có sẵn | Bổ sung reuse trong `start()`, quyết định trả về, ngân sách attempt, verifier và lỗi có cấu trúc |
| `silver/lookup.py` | Tạo mới | Nối kết quả Bronze với identity, hồ sơ execution và catalog |
| `tests/test_execution_id.py` | Sửa file đã có trong workspace | Cập nhật giao diện trả về và kiểm chứng các nhánh P1-07 |
| `P1-07-changes.md` | Tạo mới | Chính báo cáo này, có giải thích và code cũ/mới |

Không thay đổi `silver/identity.py`, `silver/transform_spec.py`, `silver/db.py`,
module download Bronze hoặc SQL trong lượt này. Không tạo thư mục test/docs mới.
Các thay đổi có sẵn ở những file khác được giữ nguyên.

## 3. `silver/builds.py`: từng thay đổi và lý do

### 3.1. Tách kiểm tra identity khỏi provenance

**Code cũ:**

```python
_require_same(build, {**identity, **{key: request[key] for key in _PROVENANCE}})
```

Mọi yêu cầu cùng build đều phải có cùng Bronze ID, file-checks và plan. Vì vậy
Bronze run mới bị chặn trước khi có thể xét reuse.

**Code mới — kiểm tra chung:**

```python
_require_same(build, identity)
```

`identity` vẫn bao gồm `silver_build_id`, `snapshot_id`, `transform_spec_hash`
và `input_fingerprint`. Fingerprint khác trong cùng build vẫn báo `BuildConflict`.

**Code mới — chỉ kiểm tra provenance khi cần chạy transform:**

```python
reused = build['status'] == 'SUCCEEDED'
if reused:
    self._verify_reuse(build, verify_manifest)
    decision = 'REUSE'
else:
    _require_same(build, {key: request[key] for key in _PROVENANCE})
    # Kiểm tra RUNNING và ngân sách, rồi tạo attempt transform.
```

Reuse được phép có provenance Bronze mới. Retry build thất bại vẫn phải giữ
provenance của build gốc. Với cùng execution ID, code tiếp tục yêu cầu toàn bộ
thông tin request khớp execution đã ghi.

### 3.2. Thay nhánh từ chối build thành công bằng nhánh reuse

**Code cũ:**

```python
if build['status'] == 'SUCCEEDED':
    raise InvalidTransition('A successful build cannot be restarted; reuse belongs to P1-07')
```

**Code mới:**

```python
reused = build['status'] == 'SUCCEEDED'
if reused:
    self._verify_reuse(build, verify_manifest)
    decision = 'REUSE'
```

Sau khi verifier chấp nhận, câu INSERT execution ghi:

- `status = 'REUSED'`;
- `finished_at = CURRENT_TIMESTAMP`;
- manifest ref/hash và quality report được lấy từ build thành công;
- Bronze ID và hồ sơ được lấy từ request mới.

Chỉ nhánh transform mới UPDATE build:

```python
if not reused:
    cursor.execute(...)
```

Do đó reuse không đổi `bronze_run_id`, `current_execution_id`, trạng thái,
thời gian, manifest hoặc projection của build cũ.

### 3.3. Thay đổi giao diện `start()`

**Code cũ:**

```python
def start(self, spec: BuildSpec, execution: ExecutionInput) -> dict:
    ...
    return result  # Dòng execution trực tiếp.
```

**Code mới:**

```python
def start(
    self, spec: BuildSpec, execution: ExecutionInput, *,
    verify_manifest: Callable[[dict, str, str], bool] | None = None,
    max_attempts: int = 3,
) -> dict:
    ...
    return {'decision': decision, 'execution': result}
```

Đây là thay đổi giao diện đối với caller:

```python
# Cũ
execution = catalog.start(spec, request)
execution_id = execution['execution_id']

# Mới
result = catalog.start(spec, request, verify_manifest=verifier)
execution = result['execution']
execution_id = execution['execution_id']
```

| `decision` | Ý nghĩa | Cách sử dụng |
|---|---|---|
| `BUILD` | Đã tạo execution transform đầu tiên | Bên điều phối có thể khởi chạy transform |
| `RETRY` | Đã tạo execution transform mới cho build FAILED | Khởi chạy attempt mới |
| `REUSE` | Đã xác minh kết quả cũ và ghi execution REUSED | Dùng manifest trong execution |
| `EXISTING` | Yêu cầu này đã được ghi | Không khởi chạy thêm job chỉ vì nhận lại execution RUNNING |

`EXISTING` có thể chứa execution RUNNING, FAILED, SUCCEEDED hoặc REUSED.
Với SUCCEEDED/REUSED, code gọi verifier lại trước khi trả kết quả, tránh việc
gửi lại UUID cũ trở thành đường bỏ qua kiểm tra output. Vì thế trường hợp gửi
lại execution thành công cũng phải cung cấp verifier.

### 3.4. Bổ sung giới hạn attempt

**Trước:** không có giới hạn số attempt ở module catalog.

**Sau:** `max_attempts` mặc định là **3 tổng attempt transform**, gồm lần đầu;
có thể truyền cấu hình khác. Phải là số nguyên dương, không chấp nhận boolean.

```python
SELECT count(*) AS attempts FROM catalog.transform_runs
WHERE silver_build_id = %s AND status <> 'REUSED'
```

Đạt giới hạn thì không thêm execution mới. Gửi lại execution ID đã có vẫn trả
`EXISTING`; không tiêu hao thêm attempt và không reset trạng thái. Retry thật
cần UUID mới nhưng UUID mới không làm reset số attempt của build.

Build RUNNING có execution hiện tại vẫn bị chặn. Module không xác định worker
hoặc Spark application đã chết; bên điều phối phải xử lý điều đó trước retry.

### 3.5. Verifier và lỗi có cấu trúc

Thêm `_verify_reuse()` và exception `ReuseUnavailable`, kế thừa
`InvalidTransition`. Exception cung cấp `error_code`, `silver_build_id`,
`manifest_ref` để caller ghi bằng chứng/incident.

| Mã lỗi | Ý nghĩa |
|---|---|
| `MANIFEST_VERIFIER_REQUIRED` | Chưa cung cấp hàm kiểm tra |
| `SILVER_MANIFEST_MISSING` | Thiếu tham chiếu hoặc hash manifest |
| `SILVER_VERIFICATION_ERROR` | Verifier phát sinh exception |
| `SILVER_OUTPUT_INVALID` | Verifier không trả đúng `True` |

Verifier nhận `(build_row, manifest_ref, manifest_sha256)`. Nó chịu trách nhiệm
đọc và kiểm tra manifest/hash/build identity/gate/output. Callback `True` cố định
không phải verifier dùng cho vận hành. Exception backend được chuyển thành mã
lỗi, không đưa raw exception text có thể chứa credential vào thông báo.

Lỗi kiểm tra làm rollback transaction; không ghi REUSED, không sửa build cũ,
không đổi build ID. P1-07 chưa tự ghi bảng incident hoặc phục hồi output;
các trường exception là đầu vào để nối phần đó sau này.

### 3.6. Khóa, UUID và rollback

Giữ thứ tự khóa build trước execution. Các request cùng build được tuần tự hóa
bằng `SELECT ... FOR UPDATE`.

- Cùng UUID và cùng request: trả `EXISTING`.
- Cùng UUID nhưng khác request/build: báo `BuildConflict`.
- Nếu hai build khác nhau tranh cùng UUID sau bước SELECT, INSERT thua báo lỗi,
  rollback toàn transaction, kể cả build mới vừa INSERT.
- `_require_same()` chuyển UUID lấy từ DB sang chuỗi khi so sánh trường
  `execution_id`, hỗ trợ driver/caller trả UUID ở hai dạng khác nhau.

## 4. `silver/lookup.py`: module mới

`lookup_build()` nhận:

- `download_result`, `source_plan`, `transform_spec`;
- UUID Silver `execution_id` do caller tạo trước;
- `catalog`, callback `read_bytes(s3_uri)`;
- `verify_manifest`, `max_attempts`;
- tùy chọn `airflow_dag_run_id` và `output_prefix`.

Thứ tự xử lý:

1. Gọi `make_build_spec()`: dùng trạng thái VERIFIED, ghép đúng run/commit và
   tính identity từ các thông tin đã ghi.
2. Chuẩn hóa UUID Silver. UUID download trong kết quả Bronze không tự trở thành
   UUID execution Silver.
3. Từ `plan_ref` suy ra đường dẫn `evidence/file-checks.json` cùng run; lấy
   `report_ref` của lượt download hiện tại.
4. Đọc đúng **hai hồ sơ JSON**, ghép metadata với download result và tính SHA-256
   trên byte JSON thực tế. Report mới phải tương ứng kết quả download được truyền.
5. Tạo `ExecutionInput`, gọi `catalog.start()` và trả nguyên quyết định.

File-checks thành công đầu tiên có thể khác report của lượt download mới. Code
không dùng hash report mới thay hash file-checks gốc, không hash lại dict đã
serialize theo cách khác. Không đọc lại Parquet, footer hoặc nội dung nguồn trên
Hugging Face. Việc ghép hồ sơ JSON để lưu đúng audit không phải P1-05 revalidation.

Prefix mặc định:

```text
s3://silver/builds/<silver_build_id>/attempts/<execution_id>/
```

Đây là đích dự kiến của attempt mới, chưa có thao tác ghi output. Với REUSE,
output thực tế lấy từ manifest cũ; prefix request mới không có nghĩa đã tạo thêm
Parquet. Có thể truyền `output_prefix` riêng cho bucket khác.

Caller phải cung cấp `read_bytes` đọc URI chính xác bằng credentials phù hợp;
module không tự dùng MinIO root. Ví dụ nối với một `Storage` Bronze đã cấu hình:

```python
from urllib.parse import urlsplit
from silver.lookup import lookup_build

def read_bronze_json(uri):
    parts = urlsplit(uri)
    if parts.scheme != 's3' or parts.netloc != bronze_store.bucket:
        raise ValueError('Unexpected Bronze bucket')
    return bronze_store.read_bytes(parts.path.removeprefix('/'))

result = lookup_build(
    download_result=download_result,
    source_plan=source_plan,
    transform_spec=transform_spec,
    execution_id=silver_execution_id,  # Tạo trước, giữ nguyên khi gửi lại.
    catalog=catalog,
    read_bytes=read_bronze_json,
    verify_manifest=verifier,         # Cài verifier thật khi có manifest nghiệp vụ.
)
execution = result['execution']
# Chỉ decision BUILD/RETRY mới cho phép khởi chạy transform mới.
```

Các biến `bronze_store`, `catalog`, `verifier`, input và ID trong ví dụ là các
đối tượng do bên gọi chuẩn bị; đây chưa phải CLI/DAG tự chạy hoàn chỉnh.

## 5. `tests/test_execution_id.py`: cập nhật file có sẵn

Các test trước đó đọc dòng execution trực tiếp từ `start()`. Nay helper `start()`
trong test lấy `result['execution']`; các test quyết định gọi catalog trực tiếp
để kiểm tra `decision`.

```python
# Cũ
first = self.catalog.start(self.spec, self.run)

# Mới trong helper test
return self.catalog.start(spec, execution, **kwargs)['execution']
```

Bổ sung kiểm chứng reuse từ Bronze khác, giữ nguyên build, idempotency, request
xung đột, fingerprint trong cùng build, không kiểm tra fingerprint giữa hai build,
ngân sách attempt, output không hợp lệ, callback lỗi, request đồng thời và luồng
lookup → catalog.

Thay test upgrade schema cũ bằng các kiểm chứng phù hợp schema hiện tại: test cũ
cố ADD lại cột `plan_ref` đã có, rồi chạy script legacy xóa provenance, không còn
phù hợp catalog hiện tại cần lưu provenance cho từng execution. Không sửa hoặc
chạy script SQL legacy đó trong lượt này.

## 6. Kết quả kiểm chứng và giới hạn

- **16 test đạt** trên PostgreSQL 16.15 tạm, database riêng, không dùng database
  nghiệp vụ. Có kiểm chứng đồng thời bằng transaction PostgreSQL thật.
- Biên dịch Python thành công cho hai module triển khai.
- PostgreSQL tạm chạy ở cổng 55439, đã dừng sau kiểm chứng; không cài server vào
  hệ thống. Package được giải nén dưới `/tmp`.
- Không gọi Hugging Face, không đọc/ghi MinIO thật, không thay schema/database
  dự án. Test dùng JSON/verifier fixture và PostgreSQL tạm, chưa phải nghiệm thu
  manifest Silver nghiệp vụ trên MinIO.
- Chưa nối Airflow/Spark (P1-08), chưa transform nghiệp vụ, chưa xuất bản manifest
  Silver thật (P3-07), chưa nạp projection và chưa có kho incident đầy đủ (P2-06).
- Schema SQL hiện tại đã có REUSED và các cột cần dùng. Database cũ phải có cùng
  cấu trúc trước khi chạy module mới; lượt này không tự ALTER database đang có.
- `sql/update_silver_execution_id.sql` là script legacy có thao tác xóa provenance
  execution, không dùng script đó để áp dụng P1-07 với schema hiện tại.

Lệnh kiểm chứng (DSN trỏ **PostgreSQL tạm đã chuẩn bị**, không phải production):

```bash
CATALOG_TEST_DSN='host=/tmp port=55439 user=postgres dbname=postgres' \
  .venv/bin/python -m unittest discover -s tests -v
```

## 7. Diff chính xác của file triển khai đã tồn tại

Diff bên dưới lấy từ bản file ngay trước lượt P1-07 và bản sau triển khai.
Dòng `-` là code cũ; dòng `+` là code mới. File mới `silver/lookup.py` được giải
thích ở mục 4; không có bản cũ để so sánh.

```diff
--- before-P1-07/silver/builds.py
+++ after-P1-07/silver/builds.py
@@ -1,4 +1,4 @@
-"""Transactional build/execution history, without identity, reuse or transforms.
+"""Transactional build/execution history with build, retry and verified reuse.
 
 Callers supply identities and verified input references (P1-05/P1-06). The
 execution_id must be supplied by the caller, stable on redelivery and different
@@ -20,6 +20,16 @@
 
 class InvalidTransition(ValueError):
     """The requested state change is not allowed."""
+
+
+class ReuseUnavailable(InvalidTransition):
+    """Structured failure for the caller to record as an incident/evidence."""
+
+    def __init__(self, build: Mapping[str, object], error_code: str):
+        self.error_code = error_code
+        self.silver_build_id = build['silver_build_id']
+        self.manifest_ref = build['silver_manifest_ref']
+        super().__init__(f'{error_code}: cannot reuse Silver build {self.silver_build_id}')
 
 
 @dataclass(frozen=True)
@@ -63,7 +73,9 @@
 
 
 def _require_same(row: Mapping[str, object], values: Mapping[str, object]) -> None:
-    if any(row[key] != value for key, value in values.items()):
+    # psycopg2 may return UUID objects while requests carry canonical strings.
+    if any((str(row[key]) if key == 'execution_id' else row[key]) != value
+           for key, value in values.items()):
         raise BuildConflict('Existing identity, provenance or request differs')
 
 
@@ -80,7 +92,8 @@
     """Small interface over the two P1-04 tables.
 
     Each method owns a connection/transaction from the injected factory.
-    Methods return row dictionaries with PostgreSQL timestamptz values.
+    start() returns a decision and execution row; other methods return rows.
+    Row timestamps are PostgreSQL timestamptz values.
     This is a history module, not a scheduler or distributed job lease.
     """
 
@@ -97,19 +110,27 @@
             cursor.execute('SELECT * FROM catalog.transform_runs WHERE execution_id = %s', (execution_id,))
             return cursor.fetchone()
 
-    def start(self, spec: BuildSpec, execution: ExecutionInput) -> dict:
-        """Start a new build or retry a FAILED build with unchanged provenance.
-
-        A repeated execution_id with identical arguments returns its original
-        execution, even after it finished. SUCCEEDED builds require the future
-        reuse path; RUNNING builds reject a second active execution.
+    def start(
+        self, spec: BuildSpec, execution: ExecutionInput, *,
+        verify_manifest: Callable[[dict, str, str], bool] | None = None,
+        max_attempts: int = 3,
+    ) -> dict:
+        """Return {decision, execution}: BUILD, RETRY, REUSE or EXISTING.
+
+        Only BUILD/RETRY authorize a new transform. Redelivery keeps the UUID;
+        a genuine retry needs a new UUID and unchanged build provenance.
+        max_attempts includes the first transform and excludes REUSED rows.
+        Reuse requires a verifier for the stored manifest and its outputs.
+        No fingerprint lookup across different builds is performed.
         """
+        if type(max_attempts) is not int or max_attempts < 1:
+            raise ValueError('max_attempts must be a positive integer')
         identity, request = asdict(spec), asdict(execution)
         _validate(identity)
         _validate(request, optional=('airflow_dag_run_id', 'output_prefix'))
         request['execution_id'] = _canonical_execution_id(execution.execution_id)
         values = {**identity, **request}
-        execution_id = values["execution_id"]
+        execution_id = request['execution_id']
         with transaction(self._connect) as cursor:
             cursor.execute('''
                 INSERT INTO catalog.silver_builds (
@@ -126,47 +147,83 @@
             build = cursor.fetchone()
             if build is None:
                 raise BuildConflict('The snapshot/spec already belongs to another build ID')
-            _require_same(build, {**identity, **{key: request[key] for key in _PROVENANCE}})
+            _require_same(build, identity)
             cursor.execute('SELECT * FROM catalog.transform_runs WHERE execution_id = %s', (execution_id,))
             previous = cursor.fetchone()
             if previous is not None:
                 _require_same(previous, {'silver_build_id': spec.silver_build_id, **request})
-                return previous
-            if build['status'] == 'SUCCEEDED':
-                raise InvalidTransition('A successful build cannot be restarted; reuse belongs to P1-07')
-            if build['status'] == 'RUNNING' and build['current_execution_id'] is not None:
-                raise InvalidTransition('Build already has a running execution; no automatic takeover')
+                if previous['status'] in {'SUCCEEDED', 'REUSED'}:
+                    self._verify_reuse(build, verify_manifest)
+                return {'decision': 'EXISTING', 'execution': previous}
+
+            reused = build['status'] == 'SUCCEEDED'
+            if reused:
+                self._verify_reuse(build, verify_manifest)
+                decision = 'REUSE'
+            else:
+                _require_same(build, {key: request[key] for key in _PROVENANCE})
+                if build['status'] == 'RUNNING' and build['current_execution_id'] is not None:
+                    raise InvalidTransition('Build already has a running execution; no automatic takeover')
+                if build['status'] not in {'RUNNING', 'FAILED'}:
+                    raise InvalidTransition('Build cannot start from its current status')
+                cursor.execute('''
+                    SELECT count(*) AS attempts FROM catalog.transform_runs
+                    WHERE silver_build_id = %s AND status <> 'REUSED'
+                ''', (spec.silver_build_id,))
+                if cursor.fetchone()['attempts'] >= max_attempts:
+                    raise InvalidTransition('Transform attempt budget exhausted')
+                decision = 'RETRY' if build['status'] == 'FAILED' else 'BUILD'
+
+            values.update(
+                status='REUSED' if reused else 'RUNNING',
+                silver_manifest_ref=build['silver_manifest_ref'] if reused else None,
+                silver_manifest_sha256=build['silver_manifest_sha256'] if reused else None,
+                quality_report_ref=build['quality_report_ref'] if reused else None,
+            )
             cursor.execute('''
                 INSERT INTO catalog.transform_runs (
                     execution_id, silver_build_id, bronze_run_id,
                     file_checks_ref, file_checks_sha256, plan_ref, plan_sha256,
-                    source_lock_sha256,
-                    verification_report_ref, verification_report_sha256,
-                    airflow_dag_run_id, output_prefix, status
+                    source_lock_sha256, verification_report_ref, verification_report_sha256,
+                    airflow_dag_run_id, output_prefix, status, finished_at,
+                    silver_manifest_ref, silver_manifest_sha256, quality_report_ref
                 ) VALUES (
                     %(execution_id)s, %(silver_build_id)s, %(bronze_run_id)s,
                     %(file_checks_ref)s, %(file_checks_sha256)s, %(plan_ref)s, %(plan_sha256)s,
-                    %(source_lock_sha256)s,
-                    %(verification_report_ref)s, %(verification_report_sha256)s,
-                    %(airflow_dag_run_id)s, %(output_prefix)s, 'RUNNING'
+                    %(source_lock_sha256)s, %(verification_report_ref)s, %(verification_report_sha256)s,
+                    %(airflow_dag_run_id)s, %(output_prefix)s, %(status)s,
+                    CASE WHEN %(status)s = 'REUSED' THEN CURRENT_TIMESTAMP ELSE NULL END,
+                    %(silver_manifest_ref)s, %(silver_manifest_sha256)s, %(quality_report_ref)s
                 ) ON CONFLICT (execution_id) DO NOTHING RETURNING *
             ''', values)
             result = cursor.fetchone()
             if result is None:
-                # Another build may have claimed this caller-supplied UUID
-                # after the SELECT above. Never silently accept its request.
-                cursor.execute('SELECT * FROM catalog.transform_runs WHERE execution_id = %s', (execution_id,))
-                previous = cursor.fetchone()
-                if previous is None:
-                    raise BuildConflict('Execution ID conflicted but no execution is available')
-                _require_same(previous, {'silver_build_id': spec.silver_build_id, **request})
-                return previous
-            cursor.execute('''
-                UPDATE catalog.silver_builds SET current_execution_id = %s, status = 'RUNNING',
-                    finished_at = NULL, error_code = NULL, error_ref = NULL,
-                    updated_at = CURRENT_TIMESTAMP WHERE silver_build_id = %s
-            ''', (execution_id, spec.silver_build_id))
-            return result
+                # The build lock serializes requests for this build. A UUID
+                # collision here belongs to another build: roll back our writes.
+                raise BuildConflict('Execution ID was claimed by a different build')
+            if not reused:
+                cursor.execute('''
+                    UPDATE catalog.silver_builds SET current_execution_id = %s, status = 'RUNNING',
+                        finished_at = NULL, error_code = NULL, error_ref = NULL,
+                        updated_at = CURRENT_TIMESTAMP WHERE silver_build_id = %s
+                ''', (execution_id, spec.silver_build_id))
+            return {'decision': decision, 'execution': result}
+
+    @staticmethod
+    def _verify_reuse(build: Mapping[str, object], verify_manifest: Callable | None) -> None:
+        if not callable(verify_manifest):
+            raise ReuseUnavailable(build, 'MANIFEST_VERIFIER_REQUIRED')
+        if not build['silver_manifest_ref'] or not build['silver_manifest_sha256']:
+            raise ReuseUnavailable(build, 'SILVER_MANIFEST_MISSING')
+        try:
+            valid = verify_manifest(
+                dict(build), build['silver_manifest_ref'], build['silver_manifest_sha256'],
+            )
+        except Exception:
+            # Do not expose a backend exception containing credentials or URLs.
+            raise ReuseUnavailable(build, 'SILVER_VERIFICATION_ERROR') from None
+        if valid is not True:
+            raise ReuseUnavailable(build, 'SILVER_OUTPUT_INVALID')
 
     @staticmethod
     def _lock_execution(cursor, execution_id):
```
