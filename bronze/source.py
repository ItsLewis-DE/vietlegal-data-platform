from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from uuid import uuid4

from huggingface_hub import HfApi
from huggingface_hub.errors import HfHubHTTPError
from huggingface_hub.utils import validate_repo_id
import httpx
import yaml


CURRENT_CONFIGS = frozenset({"metadata", "content", "relationships"})
COMMIT_PATTERN = re.compile(r"[0-9a-f]{40}")
RUN_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")


@dataclass(frozen=True)
class SourceConfig:
    repo_id: str #Tên repo
    repo_type: str #Loại repo
    source_revision: str #Commit muốn lấy
    scope: str #Nhãn của dự án 
    configs: tuple[str, ...] #Danh sách các tập dữ liệu cần lấy

    @classmethod
    def from_mapping(cls, data: object) -> SourceConfig:
        fields = {"repo_id", "repo_type", "source_revision", "scope", "configs"}
        if not isinstance(data, dict) or set(data) != fields:
            raise ValueError("Cấu hình phải có đúng các trường: " + ", ".join(sorted(fields)))
        for name in fields - {"configs"}:
            if not isinstance(data[name], str) or not data[name].strip():
                raise ValueError(f"{name} phải là chuỗi không rỗng")
            if data[name] != data[name].strip():
                raise ValueError(f"{name} không được có khoảng trắng ở đầu/cuối")
        validate_repo_id(data["repo_id"])
        if data["repo_type"] != "dataset":
            raise ValueError("Bước này chỉ hỗ trợ repo_type: dataset")
        configs = data["configs"]
        if (
            not isinstance(configs, list)
            or not all(isinstance(item, str) for item in configs)
            or len(configs) != 3
            or set(configs) != CURRENT_CONFIGS
            or data["scope"] != "current_v1"
        ):
            raise ValueError(
                "current_v1 yêu cầu đúng ba config: metadata, content, relationships"
            )
        return cls(**{**data, "configs": tuple(configs)})


def load_config(path: Path) -> SourceConfig:
    return SourceConfig.from_mapping(yaml.safe_load(path.read_text(encoding="utf-8")))


def _read_record(path: Path, config: SourceConfig, run_id: str) -> dict:
    record = json.loads(path.read_text(encoding="utf-8"))
    expected = {
        "record_version": 1,
        "run_id": run_id,
        "repo_id": config.repo_id,
        "repo_type": config.repo_type,
        "requested_revision": config.source_revision,
        "scope": config.scope,
        "configs": list(config.configs),
        "status": "SOURCE_PINNED",
    }
    if not isinstance(record, dict) or any(record.get(k) != v for k, v in expected.items()):
        raise ValueError("Hồ sơ run không khớp cấu hình; dùng run_id mới cho lần nạp mới")
    commit = record.get("source_revision")
    if not isinstance(commit, str) or not COMMIT_PATTERN.fullmatch(commit):
        raise ValueError("Hồ sơ run không có commit đầy đủ hợp lệ")
    if COMMIT_PATTERN.fullmatch(config.source_revision) and commit != config.source_revision:
        raise ValueError("Commit trong hồ sơ run khác commit được yêu cầu")
    resolved_at = record.get("resolved_at")
    if not isinstance(resolved_at, str) or not resolved_at.endswith("+00:00"):
        raise ValueError("Hồ sơ run không có resolved_at theo UTC")
    datetime.fromisoformat(resolved_at)
    return record


def _write_record(path: Path, record: dict) -> None:
    # Only the holder of this run's lock can publish. A reader either sees the
    # complete old record or the complete new record, never partially written JSON.
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, suffix=".tmp", delete=False
        ) as stream:
            temporary = Path(stream.name)
            json.dump(record, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def pin_source(
    config: SourceConfig,
    *,
    run_id: str,
    runs_dir: Path,
    api: HfApi | None = None,
) -> dict:
    if not RUN_PATTERN.fullmatch(run_id):
        raise ValueError("run_id chỉ được chứa chữ, số, dấu - hoặc _, tối đa 128 ký tự")
    run_dir = runs_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    record_path = run_dir / "source-lock.json"

    if record_path.exists():
        return _read_record(record_path, config, run_id)

    client = api if api is not None else HfApi()
    info = client.dataset_info(
        repo_id=config.repo_id,
        revision=config.source_revision,
        expand=["sha"],
        timeout=30,
    )
    commit = info.sha
    if not isinstance(commit, str) or not COMMIT_PATTERN.fullmatch(commit):
        raise ValueError("Hugging Face không trả về commit đầy đủ hợp lệ")
    if COMMIT_PATTERN.fullmatch(config.source_revision) and commit != config.source_revision:
        raise ValueError("Commit nguồn trả về khác commit được yêu cầu")

    record = {
        "record_version": 1,
        "run_id": run_id,
        "repo_id": config.repo_id,
        "repo_type": config.repo_type,
        "requested_revision": config.source_revision,
        "source_revision": commit,
        "scope": config.scope,
        "configs": list(config.configs),
        "resolved_at": datetime.now(timezone.utc).isoformat(),
        "status": "SOURCE_PINNED",
    }
    _write_record(record_path, record)
    return record


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bronze bước 1: chốt nguồn và commit")
    parser.add_argument("--config", type=Path, default=Path("configs/bronze-source.yaml"))
    parser.add_argument("--run-id", default=None, help="Dùng lại ID cũ để đọc commit đã chốt")
    parser.add_argument("--runs-dir", type=Path, default=Path("var/bronze/runs"))
    args = parser.parse_args(argv)
    try:
        record = pin_source(
            load_config(args.config),
            run_id=args.run_id if args.run_id is not None else f"run-{uuid4().hex}",
            runs_dir=args.runs_dir,
        )
    except (OSError, ValueError, yaml.YAMLError, HfHubHTTPError, httpx.HTTPError):
        # Avoid echoing exception text that might contain credential-bearing URLs.
        print(
            "Không chốt được nguồn: kiểm tra cấu hình, hồ sơ run, quyền truy cập "
            "và kết nối Hugging Face. Hồ sơ đã có không bị ghi đè.",
            file=sys.stderr,
        )
        return 1
    print(json.dumps(record, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
