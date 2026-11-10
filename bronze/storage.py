"""Read/write Bronze objects in MinIO, with create-only publication."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv


class Storage:
    def __init__(self, client, *, bucket: str = "bronze", runs_prefix: str = "runs"):
        if not bucket or "/" in bucket:
            raise ValueError("Tên bucket MinIO không hợp lệ")
        prefix = runs_prefix.strip("/")
        if not prefix or any(part in {"", ".", ".."} for part in prefix.split("/")):
            raise ValueError("Prefix run MinIO không hợp lệ")
        self.client = client
        self.bucket = bucket
        self.runs_prefix = prefix

    @classmethod
    def from_env(cls) -> Storage:
        # Existing environment variables take precedence over the project's .env.
        load_dotenv(".env", override=False)
        endpoint = os.getenv("MINIO_ENDPOINT") or f"http://localhost:{os.getenv('MINIO_API_PORT', '9000')}"
        application_key = os.getenv("MINIO_ACCESS_KEY")
        application_secret = os.getenv("MINIO_SECRET_KEY")
        if bool(application_key) != bool(application_secret):
            raise ValueError("Phải cấu hình cùng lúc MINIO_ACCESS_KEY và MINIO_SECRET_KEY")
        access_key = application_key or os.getenv("MINIO_ROOT_USER")
        secret_key = application_secret or os.getenv("MINIO_ROOT_PASSWORD")
        if not access_key or not secret_key:
            raise ValueError("Thiếu MINIO_ACCESS_KEY/MINIO_SECRET_KEY hoặc tài khoản MinIO trong .env")
        if not endpoint.startswith(("http://", "https://")):
            raise ValueError("MINIO_ENDPOINT phải bắt đầu bằng http:// hoặc https://")
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=os.getenv("MINIO_REGION", "us-east-1"),
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=10,
                read_timeout=30,
                retries={"mode": "standard", "max_attempts": 3},
            ),
        )
        return cls(
            client,
            bucket=os.getenv("MINIO_BUCKET", "bronze"),
            runs_prefix=os.getenv("MINIO_RUNS_PREFIX", "runs"),
        )

    def key(self, run_id: str, relative_path: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", run_id):
            raise ValueError("run_id MinIO không hợp lệ")
        if relative_path.startswith("/") or any(
            part in {"", ".", ".."} for part in relative_path.split("/")
        ):
            raise ValueError("Đường dẫn object tương đối không hợp lệ")
        return f"{self.runs_prefix}/{run_id}/{relative_path}"

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def read_bytes(self, key: str) -> bytes:
        return b"".join(self.iter_bytes(key))

    def iter_bytes(self, key: str, chunk_size: int = 1024 * 1024):
        """Stream a binary object and close the response, including on errors."""
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as error:
            # NoSuchBucket and AccessDenied must propagate, never look like a
            # missing run which could otherwise trigger unintended source calls.
            if error.response["Error"]["Code"] == "NoSuchKey":
                raise FileNotFoundError(self.uri(key)) from error
            raise
        body = response["Body"]
        try:
            while chunk := body.read(chunk_size):
                yield chunk
        finally:
            body.close()

    def read_optional(self, key: str) -> bytes | None:
        try:
            return self.read_bytes(key)
        except FileNotFoundError:
            return None

    def create_json(self, key: str, document: dict) -> bool:
        """Publish a complete object only if absent; False means another writer won.

        Unsupported conditional writes are surfaced as errors. Never fall back
        to an unconditional PUT or a HEAD-then-PUT sequence.
        """
        payload = (json.dumps(document, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        for attempt in range(3):
            try:
                self.client.put_object(
                    Bucket=self.bucket,
                    Key=key,
                    Body=payload,
                    ContentType="application/json; charset=utf-8",
                    IfNoneMatch="*",
                )
                return True
            except ClientError as error:
                code = error.response["Error"]["Code"]
                if code == "PreconditionFailed":
                    return False
                if code == "ConditionalRequestConflict" and attempt < 2:
                    continue
                raise
        raise RuntimeError("Không công bố được object MinIO")

    def create_file(self, key: str, path: Path) -> bool:
        """Upload a seekable local file using a single conditional PUT.

        Current source files fit within the conservative 5 GiB single-PUT limit.
        Do not silently switch to an unconditional multipart upload helper.
        """
        size = path.stat().st_size
        if size > 5 * 1024**3:
            raise ValueError("Tệp vượt giới hạn PUT đơn 5 GiB; cần triển khai multipart")
        with path.open("rb") as body:
            for attempt in range(3):
                body.seek(0)
                try:
                    self.client.put_object(
                        Bucket=self.bucket, Key=key, Body=body,
                        ContentLength=size, ContentType="application/octet-stream",
                        IfNoneMatch="*",
                    )
                    return True
                except ClientError as error:
                    code = error.response["Error"]["Code"]
                    if code == "PreconditionFailed":
                        return False
                    if code == "ConditionalRequestConflict" and attempt < 2:
                        continue
                    raise
        raise RuntimeError("Không upload được object MinIO")


# Keep existing step-2 clients working after the Storage rename.
BronzeStore = Storage
