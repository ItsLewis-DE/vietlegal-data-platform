"""Bronze step 2: plan files at the commit saved by step 1, without downloading."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import re
import sys

from botocore.exceptions import BotoCoreError, ClientError
from huggingface_hub import HfApi
from huggingface_hub.errors import HfHubHTTPError
import httpx

from bronze.source import COMMIT_PATTERN, RUN_PATTERN, SourceConfig, _read_record
from bronze.storage import BronzeStore


FILE_PATHS = {
    "metadata": "data/metadata.parquet",
    "content": "data/content.parquet",
    "relationships": "data/relationships.parquet",
}
SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")


def _utc_timestamp(value: object) -> None:
    if not isinstance(value, str) or not value.endswith("+00:00"):
        raise ValueError("Thời điểm trong hồ sơ phải là ISO 8601 theo UTC")
    datetime.fromisoformat(value)


def _load_source(store: BronzeStore, run_id: str) -> tuple[dict, str]:
    raw = store.read_bytes(store.key(run_id, "source-lock.json"))
    source = json.loads(raw)
    if not isinstance(source, dict):
        raise ValueError("source-lock.json phải chứa một object JSON")
    if (
        source.get("record_version") != 1
        or source.get("run_id") != run_id
        or source.get("status") != "SOURCE_PINNED"
    ):
        raise ValueError("source-lock.json chưa chốt nguồn hoặc không khớp run_id")
    commit = source.get("source_revision")
    if not isinstance(commit, str) or not COMMIT_PATTERN.fullmatch(commit):
        raise ValueError("source-lock.json không có commit đầy đủ hợp lệ")
    _utc_timestamp(source.get("resolved_at"))
    config = SourceConfig.from_mapping({
        "repo_id": source.get("repo_id"),
        "repo_type": source.get("repo_type"),
        "source_revision": source.get("requested_revision"),
        "scope": source.get("scope"),
        "configs": source.get("configs"),
    })
    _read_record(raw, config, run_id)
    return source, hashlib.sha256(raw).hexdigest()


def _capture_metadata(info) -> dict:
    """Save metadata evidence used for the plan, not dataset payload bytes."""
    card = info.card_data.to_dict() if info.card_data is not None else {}
    return {
        "source_revision": info.sha,
        "files": [
            {
                "source_path": item.rfilename,
                "size_bytes": item.size,
                "lfs_size_bytes": item.lfs.size if item.lfs is not None else None,
                "lfs_sha256": item.lfs.sha256 if item.lfs is not None else None,
            }
            for item in (info.siblings or [])
            if item.rfilename in FILE_PATHS.values()
        ],
        "card_configs": card.get("configs"),
        "card_dataset_info": card.get("dataset_info"),
    }


def _index(items: object, key: str) -> dict:
    if not isinstance(items, list):
        raise ValueError(f"Metadata nguồn phải có danh sách {key}")
    result = {}
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get(key), str):
            raise ValueError(f"Metadata nguồn thiếu {key}")
        name = item[key]
        if name in result:
            raise ValueError(f"Metadata nguồn trùng {key}: {name}")
        result[name] = item
    return result


def _planned_files(source: dict, metadata: dict) -> list[dict]:
    if metadata.get("source_revision") != source["source_revision"]:
        raise ValueError("Metadata nguồn không thuộc commit đã chốt")
    files = _index(metadata.get("files"), "source_path")
    configs = _index(metadata.get("card_configs"), "config_name")
    card_info = metadata.get("card_dataset_info")
    if isinstance(card_info, dict):
        card_info = [card_info]
    descriptions = _index(card_info, "config_name")
    planned = []
    for name in source["configs"]:
        path = FILE_PATHS[name]
        if path not in files:
            raise ValueError(f"Thiếu tệp bắt buộc tại commit đã chốt: {path}")
        declaration = configs.get(name, {}).get("data_files")
        if declaration != [{"split": "data", "path": path}]:
            raise ValueError(f"Config {name} không khớp bố cục tệp của current_v1")
        item = files[path]
        size = item.get("size_bytes")
        if type(size) is not int or size <= 0 or item.get("lfs_size_bytes") != size:
            raise ValueError(f"Dung lượng nguồn thiếu hoặc không nhất quán: {path}")
        checksum = item.get("lfs_sha256")
        if not isinstance(checksum, str) or not SHA256_PATTERN.fullmatch(checksum):
            raise ValueError(f"Thiếu SHA-256 LFS hợp lệ: {path}")
        description = descriptions.get(name, {})
        splits = _index(description.get("splits"), "name")
        rows = splits.get("data", {}).get("num_examples")
        features = description.get("features")
        if type(rows) is not int or rows < 0 or not isinstance(features, list) or not features:
            raise ValueError(f"Dataset card thiếu số dòng/schema công bố: {name}")
        _index(features, "name")
        if any("dtype" not in feature for feature in features):
            raise ValueError(f"Dataset card thiếu kiểu trường: {name}")
        planned.append({
            "config": name,
            "split": "data",
            "source_path": path,
            "storage_path": f"{name}/{name}.parquet",
            "expected_size_bytes": size,
            "expected_sha256": checksum,
            "checksum_algorithm": "sha256",
            "checksum_source": "huggingface_hub.RepoSibling.lfs.sha256",
            "source_reported_num_rows": rows,
            "source_reported_schema": features,
        })
    return planned


def _plan_content(source: dict, source_hash: str, metadata: dict, policy: dict, store: BronzeStore) -> dict:
    files = _planned_files(source, metadata)
    for item in files:
        item["storage_path"] = store.key(source["run_id"], item["storage_path"])
    return {
        "plan_version": 2,
        "ingestion_contract_version": "bronze-v1",
        "status": "PLANNED",
        "run_id": source["run_id"],
        "repo_id": source["repo_id"],
        "repo_type": source["repo_type"],
        "source_revision": source["source_revision"],
        "scope": source["scope"],
        "configs": source["configs"],
        "source_lock_ref": store.uri(store.key(source["run_id"], "source-lock.json")),
        "source_lock_sha256": source_hash,
        "metadata_source": "huggingface_hub.HfApi.dataset_info(files_metadata=True)",
        "source_metadata": metadata,
        "files": files,
        "total_expected_size_bytes": sum(item["expected_size_bytes"] for item in files),
        "download_policy": policy,
        "storage": {"backend": "s3", "bucket": store.bucket, "runs_prefix": store.runs_prefix},
    }


def plan_ingestion(
    *,
    run_id: str,
    store: BronzeStore | None = None,
    api: HfApi | None = None,
    max_concurrent_files: int = 1,
    max_attempts_per_file: int = 3,
) -> dict:
    """Read a pinned run and publish or reuse its plan. Never run step 1."""
    if not RUN_PATTERN.fullmatch(run_id):
        raise ValueError("run_id chỉ được chứa chữ, số, dấu - hoặc _, tối đa 128 ký tự")
    policy = {
        "max_concurrent_files": max_concurrent_files,
        "max_attempts_per_file": max_attempts_per_file,
    }
    if any(type(value) is not int or value <= 0 for value in policy.values()):
        raise ValueError("Giới hạn tải đồng thời và số attempt phải là số nguyên dương")
    storage = store if store is not None else BronzeStore.from_env()
    source, source_hash = _load_source(storage, run_id)
    plan_key = storage.key(run_id, "ingestion-plan.json")
    raw_plan = storage.read_optional(plan_key)

    def validate(raw: bytes) -> dict:
        plan = json.loads(raw)
        if not isinstance(plan, dict) or not isinstance(plan.get("source_metadata"), dict):
            raise ValueError("Kế hoạch đã lưu không hợp lệ; không tự ghi đè")
        expected = _plan_content(source, source_hash, plan["source_metadata"], policy, storage)
        _utc_timestamp(plan.get("planned_at"))
        if plan != {**expected, "planned_at": plan["planned_at"]}:
            raise ValueError("Kế hoạch đã lưu không khớp hồ sơ run hoặc policy")
        source_now = storage.read_bytes(storage.key(run_id, "source-lock.json"))
        if hashlib.sha256(source_now).hexdigest() != source_hash:
            raise ValueError("source-lock.json đã thay đổi trong lúc lập kế hoạch")
        return plan

    if raw_plan is not None:
        return validate(raw_plan)

    client = api if api is not None else HfApi()
    info = client.dataset_info(
        repo_id=source["repo_id"],
        revision=source["source_revision"],
        files_metadata=True,
        timeout=30,
    )
    plan = _plan_content(source, source_hash, _capture_metadata(info), policy, storage)
    plan["planned_at"] = datetime.now(timezone.utc).isoformat()
    source_now = storage.read_bytes(storage.key(run_id, "source-lock.json"))
    if hashlib.sha256(source_now).hexdigest() != source_hash:
        raise ValueError("source-lock.json đã thay đổi trong lúc lập kế hoạch")
    storage.create_json(plan_key, plan)
    return validate(storage.read_bytes(plan_key))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bronze bước 2: lập kế hoạch theo commit đã chốt")
    parser.add_argument("--run-id", required=True, help="ID đã hoàn tất bước 1")
    parser.add_argument("--max-concurrent-files", type=int, default=1)
    parser.add_argument("--max-attempts-per-file", type=int, default=3)
    args = parser.parse_args(argv)
    try:
        plan = plan_ingestion(
            run_id=args.run_id,
            max_concurrent_files=args.max_concurrent_files,
            max_attempts_per_file=args.max_attempts_per_file,
        )
    except FileNotFoundError:
        print("Không tìm thấy source-lock.json; hoàn tất bước 1 cho run_id này trước.", file=sys.stderr)
        return 1
    except ValueError as error:
        print(f"Không lập được kế hoạch: {error}", file=sys.stderr)
        return 1
    except HfHubHTTPError as error:
        print(f"Không truy vấn được Hugging Face: HTTP {error.response.status_code}.", file=sys.stderr)
        return 1
    except (BotoCoreError, ClientError):
        print("Không truy cập được MinIO: kiểm tra endpoint, tài khoản và bucket.", file=sys.stderr)
        return 1
    except (OSError, httpx.HTTPError):
        print("Không lập được kế hoạch: lỗi kết nối hoặc đọc/ghi tệp.", file=sys.stderr)
        return 1
    print(json.dumps(plan, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
