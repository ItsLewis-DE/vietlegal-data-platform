"""Bronze step 4: receive planned files via local scratch into MinIO.

No COMPLETE manifest, snapshot index, Silver handoff or business validation.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import errno
import hashlib
import json
from pathlib import Path
import random
import shutil
import sys
import tempfile
import time
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError
from huggingface_hub import hf_hub_url
from huggingface_hub.utils import build_hf_headers, get_session
import httpx

from bronze.checks import CheckError, parquet_footer, receive_bytes
from bronze.plan import _load_source, _plan_content, _utc_timestamp
from bronze.source import RUN_PATTERN
from bronze.storage import Storage


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _load_plan(store: Storage, run_id: str) -> tuple[dict, str, bytes]:
    source, source_hash = _load_source(store, run_id)
    raw = store.read_bytes(store.key(run_id, "ingestion-plan.json"))
    plan = json.loads(raw)
    try:
        if not isinstance(plan, dict):
            raise ValueError
        policy = plan["download_policy"]
        if (
            not isinstance(plan.get("source_metadata"), dict)
            or not isinstance(policy, dict)
            or set(policy) != {"max_concurrent_files", "max_attempts_per_file"}
            or any(type(value) is not int or value <= 0 for value in policy.values())
        ):
            raise ValueError
        expected = _plan_content(source, source_hash, plan["source_metadata"], policy, store)
        _utc_timestamp(plan["planned_at"])
        if plan != {**expected, "planned_at": plan["planned_at"]}:
            raise ValueError
        if any(item["expected_size_bytes"] > 5 * 1024**3 for item in plan["files"]):
            raise ValueError("Tệp vượt giới hạn PUT đơn 5 GiB")
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("Kế hoạch không hợp lệ hoặc không khớp nguồn/bucket/prefix") from error
    return plan, hashlib.sha256(raw).hexdigest(), raw


def _assert_inputs(store: Storage, plan: dict, raw_plan: bytes) -> None:
    if store.read_bytes(store.key(plan["run_id"], "ingestion-plan.json")) != raw_plan:
        raise CheckError("PLAN_CHANGED")
    source = store.read_bytes(store.key(plan["run_id"], "source-lock.json"))
    if hashlib.sha256(source).hexdigest() != plan["source_lock_sha256"]:
        raise CheckError("SOURCE_LOCK_CHANGED")


def _http_chunks(plan: dict, item: dict, client):
    url = hf_hub_url(
        repo_id=plan["repo_id"], repo_type=plan["repo_type"],
        revision=plan["source_revision"], filename=item["source_path"],
    )
    headers = build_hf_headers(headers={"Accept-Encoding": "identity"})
    with client.stream("GET", url, headers=headers, follow_redirects=True, timeout=60) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise CheckError("UNEXPECTED_HTTP_RESPONSE")
        # Preserve source bytes rather than transparently decoding HTTP payloads.
        yield from response.iter_raw(chunk_size=1024 * 1024)


def _failure(error: Exception) -> tuple[str, bool]:
    """Persist categories only, never credential-bearing URLs/exception text."""
    if isinstance(error, CheckError):
        return error.code, error.retryable
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code
        return f"HTTP_{status}", status in {408, 429} or status >= 500
    if isinstance(error, httpx.TimeoutException):
        return "NETWORK_TIMEOUT", True
    if isinstance(error, httpx.HTTPError):
        return "NETWORK_ERROR", True
    if isinstance(error, ClientError):
        code = error.response["Error"]["Code"]
        if code in {"NoSuchBucket", "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"}:
            return "MINIO_CONFIGURATION_OR_PERMISSION", False
        if code in {"NotImplemented", "InvalidRequest", "InvalidArgument"}:
            return "MINIO_UNSUPPORTED_REQUEST", False
        return "MINIO_REQUEST_FAILED", code in {
            "InternalError", "ServiceUnavailable", "SlowDown", "RequestTimeout",
            "ConditionalRequestConflict",
        }
    if isinstance(error, BotoCoreError):
        return "MINIO_CONNECTION_ERROR", True
    if isinstance(error, OSError):
        return ("LOCAL_DISK_FULL" if error.errno == errno.ENOSPC else "LOCAL_IO_ERROR"), False
    raise error


def _save_json(store: Storage, key: str, document: dict) -> dict:
    store.create_json(key, document)
    saved = json.loads(store.read_bytes(key))
    if saved != document:
        raise ValueError("Hồ sơ kiểm tra đã tồn tại với nội dung khác")
    return saved


#Nếu không tồn tại object trên minio thì trả về False còn nếu có lỗi thì raise CheckError, nếu không thì return True
def _read_destination(store: Storage, item: dict, path: Path | None, measured: dict) -> bool:
    chunks = store.iter_bytes(item["storage_path"])
    try:
        receive_bytes(chunks, path, item, measured)
    except FileNotFoundError:
        return False
    except CheckError as error:
        raise CheckError("DESTINATION_" + error.code) from error
    finally:
        chunks.close()
    return True

# Hàm này chịu trách nhiệm xử lí một file trong kế hoạch
def _receive_file(store, plan, plan_hash, raw_plan, item, client, temp_dir, sleep):
    run_id = plan["run_id"] #mã chạy
    name = item["config"] #Tên file
    scratch = Path(tempfile.mkdtemp(prefix=f"bronze-{run_id}-{name}-", dir=temp_dir)) #Thư mục tạm để xử lí file
    local = scratch / "source.parquet" #Nơi tải file từ huggingface về
    destination = scratch / "destination.parquet" #Đọc lại từ object trên minio để kiểm tra hash so với nguồn
    base = {
        "config": name, "split": item["split"],
        "source_path": item["source_path"], "storage_path": item["storage_path"],
        "expected_size_bytes": item["expected_size_bytes"],
        "expected_sha256": item["expected_sha256"],
        "checksum_algorithm": "sha256",
    } #Thông tin chung của file
    result = {**base, "verification_status": "FAILED"} #Kết quả sau khi xử lí file
    local_valid = False #có file local đạt chưa
    attempt_refs = [] #Danh sách uri dẫn tới json kết quả của các lần attempt
    max_attempts = plan["download_policy"]["max_attempts_per_file"]
    handled = (CheckError, httpx.HTTPError, BotoCoreError, ClientError, OSError)

    try:
        measured = {} #Chứa kết quả đo file thực tế
        if _read_destination(store, item, destination, measured):
            result.update(measured)
            result.update(parquet_footer(destination))
            result.update(verification_status="VERIFIED", reused=True)
            shutil.rmtree(scratch) #xóa thư mục trên local
            return result
    except handled as error:
        code, retryable = _failure(error)
        result.update(error_code=code, stage="VERIFYING_DESTINATION", retryable=retryable)
        # Repeat within a claimed attempt so that a failure has its own record.

    for attempt in range(1, max_attempts + 1):
        attempt_id = f"{name}-attempt-{attempt:03d}"
        root = f"evidence/attempts/{attempt_id}"
        start_key = store.key(run_id, root + ".started.json") #object key của json để đánh dấu lượt thử đã bắt đầu
        key = store.key(run_id, root + ".json") #object key cho Json ghi kết quả lượt thử
        ref = store.uri(key) #object key tới các file thử
        start = {
            "check_version": 1, "run_id": run_id, "plan_sha256": plan_hash,
            "config": name, "attempt": attempt, "attempt_id": attempt_id,
            "status": "STARTED", "started_at": _now(),
        } #nội dung thông tin của file start
        if not store.create_json(start_key, start):
            existing = json.loads(store.read_bytes(start_key))
            if existing.get("plan_sha256") != plan_hash:
                raise ValueError("Attempt thuộc kế hoạch khác; không ghi đè")
            previous = store.read_optional(key)
            if previous is not None:
                record = json.loads(previous)
                if record.get("plan_sha256") != plan_hash:
                    raise ValueError("Kết quả attempt thuộc kế hoạch khác")
                attempt_refs.append(ref)
                if record.get("status") == "FAILED" and record.get("retryable") is False:
                    result.update(error_code=record["error_code"], retryable=False)
                    break
            continue

        record = {
            **start, **base, "source_revision": plan["source_revision"],
            "repo_id": plan["repo_id"], "status": "FAILED", "stage": "VERIFYING_DESTINATION",
        } #Thông tin cho một lần attempt
        try:
            measured = {}
            exists = _read_destination(store, item, None if local_valid else destination, measured)
            if exists:
                record.update(measured)
                record.update(parquet_footer(local if local_valid else destination))
                record["reused"] = True #retry cho phần đọc object từ minio nhưng bị lỗi
            else:
                if not local_valid:
                    record["stage"] = "DOWNLOADING"
                    downloaded = {}
                    record["download"] = downloaded
                    chunks = _http_chunks(plan, item, client) #tải file
                    try:
                        receive_bytes(chunks, local, item, downloaded) #đưa file về local
                    finally:
                        chunks.close()
                    record["stage"] = "CHECKING_LOCAL_PARQUET"
                    try:
                        parquet_footer(local)
                    except CheckError:
                        failed_key = store.key(run_id, f"evidence/failed/{attempt_id}/payload")
                        store.create_file(failed_key, local)
                        record["failed_payload_ref"] = store.uri(failed_key)
                        raise
                    local_valid = True
                record["stage"] = "UPLOADING"
                store.create_file(item["storage_path"], local)
                record["stage"] = "VERIFYING_DESTINATION"
                measured = {}
                if not _read_destination(store, item, None, measured):
                    raise CheckError("DESTINATION_MISSING", retryable=True)
                record.update(measured)
                # Matching whole-file bytes bind the inspected local footer to
                # this destination; no second full local copy is necessary.
                record.update(parquet_footer(local))
                record["reused"] = False
            record.update(status="VERIFIED", verification_status="VERIFIED", retryable=False)
        except handled as error:
            code, retryable = _failure(error)
            record.update(error_code=code, retryable=retryable)
            # Retain any partial size/hash for diagnostics, without calling it VERIFIED.
            if measured:
                record["destination_check"] = measured
        record["finished_at"] = _now()
        _save_json(store, key, record)
        attempt_refs.append(ref)
        if record["status"] == "VERIFIED":
            result = {**record, "verification_status": "VERIFIED", "attempt_refs": attempt_refs}
            shutil.rmtree(scratch)
            return result
        result.update(error_code=record["error_code"], stage=record["stage"],
                      retryable=record["retryable"])
        if not record["retryable"]:
            break
        if attempt < max_attempts:
            sleep(min(2 ** (attempt - 1), 16) + random.uniform(0, 0.5))

    result.setdefault("error_code", "ATTEMPT_BUDGET_EXHAUSTED")
    result.update(attempt_refs=attempt_refs, local_path=str(scratch))
    return result


def download_ingestion(
    *, run_id: str, store: Storage | None = None, client=None,
    temp_dir: Path | None = None, sleep=time.sleep,
) -> dict:
    """Receive an existing plan only. Never resolve main or invoke prior steps."""
    if not isinstance(run_id, str) or not RUN_PATTERN.fullmatch(run_id):
        raise ValueError("run_id không hợp lệ")
    storage = store if store is not None else Storage.from_env()
    plan, plan_hash, raw = _load_plan(storage, run_id)
    _assert_inputs(storage, plan, raw) #Kiểm tra file plan 
    if temp_dir is not None and not temp_dir.is_dir():
        raise ValueError("Thư mục tạm phải tồn tại")
    http = client if client is not None else get_session()
    execution_id = uuid4().hex
    started_at = _now()
    with ThreadPoolExecutor(max_workers=min(len(plan["files"]), plan["download_policy"]["max_concurrent_files"])) as workers:
        futures = [workers.submit(
            _receive_file, storage, plan, plan_hash, raw, item, http, temp_dir, sleep,
        ) for item in plan["files"]]
        files = [future.result() for future in futures]
    passed = all(item["verification_status"] == "VERIFIED" for item in files)
    summary = {
        "check_version": 1, "stage": "DOWNLOAD_VERIFICATION",
        "status": "VERIFIED" if passed else "FAILED", "run_id": run_id,
        "execution_id": execution_id, "source_revision": plan["source_revision"],
        "plan_ref": storage.uri(storage.key(run_id, "ingestion-plan.json")),
        "plan_sha256": plan_hash, "source_lock_sha256": plan["source_lock_sha256"],
        "storage": plan["storage"], "started_at": started_at, "finished_at": _now(),
        "files": files,
    }
    # Keep failures/resume history without overwriting an earlier successful check.
    report_key = storage.key(run_id, f"evidence/checks/{execution_id}.json")
    _save_json(storage, report_key, summary)
    if passed:
        key = storage.key(run_id, "evidence/file-checks.json")
        storage.create_json(key, summary)
        saved = json.loads(storage.read_bytes(key))
        if saved.get("plan_sha256") != plan_hash or saved.get("status") != "VERIFIED":
            raise ValueError("file-checks.json không khớp kế hoạch; không ghi đè")
    return {**summary, "report_ref": storage.uri(report_key)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bronze bước 4: tải tệp qua local và lưu MinIO")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--temp-dir", type=Path, help="Thư mục cha chứa file tạm, mặc định thư mục tạm hệ thống")
    args = parser.parse_args(argv)
    try:
        result = download_ingestion(run_id=args.run_id, temp_dir=args.temp_dir)
    except (ValueError, KeyError, OSError, httpx.HTTPError, BotoCoreError, ClientError):
        print(
            "Không tải được Bronze: kiểm tra hồ sơ nguồn/kế hoạch, MinIO, kết nối và ổ đĩa tạm. "
            "Hồ sơ/object đã có không bị ghi đè.", file=sys.stderr,
        )
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["status"] == "VERIFIED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
