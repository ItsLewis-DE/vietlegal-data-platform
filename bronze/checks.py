"""Bounded-memory byte checks and Parquet footer inspection for reception."""

from __future__ import annotations

from contextlib import nullcontext
import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


class CheckError(ValueError):
    def __init__(self, code: str, *, retryable: bool = False):
        super().__init__(code)
        self.code = code
        self.retryable = retryable


def receive_bytes(chunks, path: Path | None, expected: dict, measured: dict) -> None:
    """Measure exact bytes and optionally write them, bounded by planned size."""
    digest = hashlib.sha256()
    measured["actual_size_bytes"] = 0
    with (path.open("wb") if path is not None else nullcontext()) as output:
        for chunk in chunks:
            measured["actual_size_bytes"] += len(chunk)
            if measured["actual_size_bytes"] > expected["expected_size_bytes"]:
                raise CheckError("SIZE_MISMATCH", retryable=True)
            if output is not None:
                output.write(chunk)
            digest.update(chunk)
    measured["actual_sha256"] = digest.hexdigest()
    if measured["actual_size_bytes"] != expected["expected_size_bytes"]:
        raise CheckError("SIZE_MISMATCH", retryable=True)
    if measured["actual_sha256"] != expected["expected_sha256"]:
        raise CheckError("SHA256_MISMATCH", retryable=True)


def parquet_footer(path: Path) -> dict:
    """Inspect footer only; do not claim to scan or validate every row."""
    try:
        metadata = pq.read_metadata(path)
        schema = metadata.schema.to_arrow_schema()
    except (pa.ArrowException, OSError) as error:
        raise CheckError("PARQUET_UNREADABLE") from error
    return {
        "parquet_footer_readable": True,
        "observed_num_rows": metadata.num_rows,
        "observed_num_row_groups": metadata.num_row_groups,
        "observed_schema": [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in schema
        ],
        "verification_scope": "bytes_and_parquet_footer",
        "all_rows_scanned": False,
    }
