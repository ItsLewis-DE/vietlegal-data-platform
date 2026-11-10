from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import hashlib
import json
from threading import Barrier
import unittest
from unittest.mock import Mock, patch

from botocore.exceptions import EndpointConnectionError
from huggingface_hub.hf_api import DatasetInfo
import httpx

from bronze.plan import main, plan_ingestion
from tests.support import memory_store, overwrite


COMMIT = "8977887f17be2defae4c5171d55562e1cde7d695"
RUN_ID = "plan-test"
SOURCE = {
    "record_version": 1,
    "run_id": RUN_ID,
    "repo_id": "th1nhng0/vietnamese-legal-documents",
    "repo_type": "dataset",
    "requested_revision": "main",
    "source_revision": COMMIT,
    "scope": "current_v1",
    "configs": ["metadata", "content", "relationships"],
    "resolved_at": "2026-11-09T06:26:02.121230+00:00",
    "status": "SOURCE_PINNED",
}


def metadata_response():
    """Build real SDK response objects from API-shaped fixture data."""
    names = SOURCE["configs"]
    return DatasetInfo(
        id=SOURCE["repo_id"],
        sha=COMMIT,
        siblings=[
            {
                "rfilename": f"data/{name}.parquet",
                "size": size,
                "blobId": "f" * 40,
                "lfs": {"size": size, "sha256": str(index + 1) * 64, "pointerSize": 133},
            }
            for index, (name, size) in enumerate(zip(names, [100, 200, 300]))
        ] + [{"rfilename": "legacy/metadata.parquet", "size": 999}],
        cardData={
            "configs": [
                {"config_name": name, "data_files": [{"split": "data", "path": f"data/{name}.parquet"}]}
                for name in names
            ],
            "dataset_info": [
                {
                    "config_name": name,
                    "features": [{"name": "id", "dtype": "string"}],
                    "splits": [{"name": "data", "num_examples": index + 10}],
                }
                for index, name in enumerate(names)
            ],
        },
    )


class PlanTests(unittest.TestCase):
    def setUp(self):
        self.store = memory_store()
        self.source_key = self.store.key(RUN_ID, "source-lock.json")
        self.store.create_json(self.source_key, SOURCE)
        self.source_bytes = self.store.read_bytes(self.source_key)
        self.plan_key = self.store.key(RUN_ID, "ingestion-plan.json")
        self.api = Mock()
        self.api.dataset_info.return_value = metadata_response()

    def plan(self, **kwargs):
        return plan_ingestion(run_id=RUN_ID, store=self.store, api=self.api, **kwargs)

    def test_plan_uses_saved_commit_and_preserves_source(self):
        with patch("pathlib.Path.mkdir", side_effect=AssertionError("No local directory")):
            plan = self.plan()
        self.api.dataset_info.assert_called_once_with(
            repo_id=SOURCE["repo_id"], revision=COMMIT, files_metadata=True, timeout=30
        )
        self.assertEqual(plan["source_revision"], COMMIT)
        self.assertEqual(plan["status"], "PLANNED")
        self.assertEqual(plan["total_expected_size_bytes"], 600)
        self.assertEqual(len(plan["files"]), 3)
        self.assertEqual(plan["files"][0]["expected_sha256"], "1" * 64)
        self.assertEqual(plan["files"][0]["source_reported_num_rows"], 10)
        self.assertEqual(plan["files"][0]["source_reported_schema"], [{"name": "id", "dtype": "string"}])
        self.assertEqual(plan["files"][0]["storage_path"], f"runs/{RUN_ID}/metadata/metadata.parquet")
        self.assertEqual(plan["source_lock_ref"], f"s3://bronze/{self.source_key}")
        self.assertEqual(plan["storage"]["bucket"], "bronze")
        self.assertEqual(plan["plan_version"], 2)
        self.assertEqual(plan["source_lock_sha256"], hashlib.sha256(self.source_bytes).hexdigest())
        self.assertEqual(self.store.read_bytes(self.source_key), self.source_bytes)
        self.assertEqual(json.loads(self.store.read_bytes(self.plan_key)), plan)
        self.assertEqual(
            set(self.store.client.objects),
            {("bronze", self.source_key), ("bronze", self.plan_key)},
        )
        self.assertNotIn("actual_size_bytes", plan["files"][0])

    def test_resume_uses_plan_without_network_or_modification(self):
        original = self.plan()
        original_bytes = self.store.read_bytes(self.plan_key)
        with patch("bronze.plan.HfApi") as factory:
            again = plan_ingestion(run_id=RUN_ID, store=self.store)
        factory.assert_not_called()
        self.assertEqual(again, original)
        self.assertEqual(self.store.read_bytes(self.plan_key), original_bytes)

    def test_step_1_is_required_and_never_invoked_implicitly(self):
        del self.store.client.objects[self.store.bucket, self.source_key]
        with self.assertRaises(FileNotFoundError):
            self.plan()
        self.api.dataset_info.assert_not_called()
        self.assertIsNone(self.store.read_optional(self.plan_key))

    def test_bad_source_record_stops_before_network(self):
        for changes in (
            {"source_revision": "main"},
            {"requested_revision": "b" * 40},
            {"run_id": "wrong-run"},
            {"status": "RECEIVING"},
            {"scope": "legacy_v1"},
            {"configs": ["metadata", "content"]},
            {"resolved_at": "not-a-date"},
        ):
            with self.subTest(changes=changes):
                overwrite(self.store, self.source_key, json.dumps({**SOURCE, **changes}).encode())
                with self.assertRaises(ValueError):
                    self.plan()
        self.api.dataset_info.assert_not_called()
        self.assertIsNone(self.store.read_optional(self.plan_key))

    def test_missing_required_file_does_not_publish(self):
        for index in range(3):
            with self.subTest(index=index):
                response = metadata_response()
                response.siblings.pop(index)
                self.api.dataset_info.return_value = response
                with self.assertRaisesRegex(ValueError, "Thiếu tệp"):
                    self.plan()
                self.assertIsNone(self.store.read_optional(self.plan_key))

    def test_metadata_from_different_commit_is_rejected(self):
        self.api.dataset_info.return_value.sha = "b" * 40
        with self.assertRaisesRegex(ValueError, "commit đã chốt"):
            self.plan()
        self.assertIsNone(self.store.read_optional(self.plan_key))

    def test_missing_or_inconsistent_size_and_lfs_hash_are_rejected(self):
        for field, value in (
            ("size", None), ("size", -1), ("size", True), ("size", 999),
            ("lfs", None),
        ):
            with self.subTest(field=field, value=value):
                response = metadata_response()
                setattr(response.siblings[0], field, value)
                self.api.dataset_info.return_value = response
                with self.assertRaises(ValueError):
                    self.plan()
                self.assertIsNone(self.store.read_optional(self.plan_key))
        for checksum in (None, "f" * 40, "z" * 64):
            with self.subTest(checksum=checksum):
                response = metadata_response()
                response.siblings[0].lfs.sha256 = checksum
                self.api.dataset_info.return_value = response
                with self.assertRaisesRegex(ValueError, "SHA-256"):
                    self.plan()

    def test_config_layout_and_card_counts_are_checked(self):
        response = metadata_response()
        response.card_data.configs[0]["data_files"][0]["path"] = "data/other.parquet"
        self.api.dataset_info.return_value = response
        with self.assertRaisesRegex(ValueError, "bố cục"):
            self.plan()
        for rows in (None, -1, True):
            response = metadata_response()
            response.card_data.dataset_info[0]["splits"][0]["num_examples"] = rows
            self.api.dataset_info.return_value = response
            with self.assertRaisesRegex(ValueError, "số dòng/schema"):
                self.plan()
        self.assertIsNone(self.store.read_optional(self.plan_key))

    def test_duplicate_source_entries_are_rejected(self):
        self.api.dataset_info.return_value.siblings.append(
            deepcopy(self.api.dataset_info.return_value.siblings[0])
        )
        with self.assertRaisesRegex(ValueError, "trùng"):
            self.plan()
        self.assertIsNone(self.store.read_optional(self.plan_key))

    def test_network_failure_can_retry_without_partial_plan(self):
        self.api.dataset_info.side_effect = httpx.ConnectError("offline")
        with self.assertRaises(httpx.ConnectError):
            self.plan()
        self.assertIsNone(self.store.read_optional(self.plan_key))
        self.assertEqual(self.store.read_bytes(self.source_key), self.source_bytes)
        self.api.dataset_info.side_effect = None
        self.assertEqual(self.plan()["status"], "PLANNED")

    def test_corrupt_or_modified_saved_plan_is_not_overwritten(self):
        original = self.plan()
        for payload in ("{bad", "[]", json.dumps({**original, "source_revision": "b" * 40})):
            with self.subTest(payload=payload):
                overwrite(self.store, self.plan_key, payload.encode())
                with self.assertRaises(ValueError):
                    self.plan()
                self.assertEqual(self.store.read_bytes(self.plan_key).decode(), payload)
        self.api.dataset_info.assert_called_once()

    def test_changed_policy_or_source_is_rejected_on_resume(self):
        self.plan()
        original_bytes = self.store.read_bytes(self.plan_key)
        with self.assertRaises(ValueError):
            self.plan(max_concurrent_files=2)
        overwrite(self.store, self.source_key, json.dumps({**SOURCE, "source_revision": "b" * 40}).encode())
        with self.assertRaises(ValueError):
            self.plan()
        self.assertEqual(self.store.read_bytes(self.plan_key), original_bytes)
        self.api.dataset_info.assert_called_once()

    def test_source_change_during_query_prevents_publication(self):
        def respond(**kwargs):
            overwrite(self.store, self.source_key, json.dumps({**SOURCE, "source_revision": "b" * 40}).encode())
            return metadata_response()
        self.api.dataset_info.side_effect = respond
        with self.assertRaisesRegex(ValueError, "đã thay đổi"):
            self.plan()
        self.assertIsNone(self.store.read_optional(self.plan_key))

    def test_concurrent_planners_publish_one_plan(self):
        barrier = Barrier(2)
        def respond(**kwargs):
            barrier.wait(timeout=5)
            return metadata_response()
        self.api.dataset_info.side_effect = respond
        with ThreadPoolExecutor(max_workers=2) as workers:
            plans = list(workers.map(lambda _: self.plan(), range(2)))
        self.assertEqual(plans[0], plans[1])
        self.assertEqual(self.api.dataset_info.call_count, 2)

    def test_failed_upload_leaves_no_partial_plan(self):
        with patch.object(self.store.client, "put_object", side_effect=EndpointConnectionError(endpoint_url="http://minio")):
            with self.assertRaises(EndpointConnectionError):
                self.plan()
        self.assertIsNone(self.store.read_optional(self.plan_key))
        self.assertEqual(self.store.read_bytes(self.source_key), self.source_bytes)
        self.assertEqual(self.plan()["status"], "PLANNED")

    def test_invalid_policy_and_run_id_stop_before_network(self):
        for policy in ({"max_concurrent_files": 0}, {"max_attempts_per_file": -1}):
            with self.subTest(policy=policy), self.assertRaises(ValueError):
                self.plan(**policy)
        for run_id in ("../escape", "/tmp/escape", "", "a/b"):
            with self.subTest(run_id=run_id), self.assertRaises(ValueError):
                plan_ingestion(run_id=run_id, store=self.store, api=self.api)
        self.api.dataset_info.assert_not_called()

    def test_cli_outputs_plan_and_returns_nonzero_on_failure(self):
        args = ["--run-id", RUN_ID]
        with patch("bronze.plan.BronzeStore.from_env", return_value=self.store), patch("bronze.plan.HfApi", return_value=self.api), redirect_stdout(StringIO()) as output:
            self.assertEqual(main(args), 0)
            self.assertEqual(json.loads(output.getvalue())["status"], "PLANNED")
        with patch("bronze.plan.BronzeStore.from_env", return_value=self.store), redirect_stderr(StringIO()) as error, redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["--run-id", "missing"]), 1)
            self.assertIn("bước 1", error.getvalue())
            self.assertEqual(output.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
