from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import hashlib
from io import BytesIO, StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
import unittest
from unittest.mock import Mock, patch

from botocore.exceptions import ReadTimeoutError
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from bronze.download import download_ingestion, main
from bronze.plan import plan_ingestion
from tests.support import memory_store, overwrite
from tests.test_plan import COMMIT, RUN_ID, SOURCE, metadata_response


def parquet_bytes():
    output = BytesIO()
    pq.write_table(pa.table({"id": ["a", "b"]}), output)
    return output.getvalue()


def prepare_run(store, *, attempts=3, concurrency=1, payload=None):
    payload = parquet_bytes() if payload is None else payload
    store.create_json(store.key(RUN_ID, "source-lock.json"), SOURCE)
    metadata = metadata_response()
    for sibling in metadata.siblings[:3]:
        sibling.size = len(payload)
        sibling.lfs.size = len(payload)
        sibling.lfs.sha256 = hashlib.sha256(payload).hexdigest()
    plan = plan_ingestion(
        run_id=RUN_ID, store=store, api=Mock(dataset_info=Mock(return_value=metadata)),
        max_attempts_per_file=attempts, max_concurrent_files=concurrency,
    )
    return plan, payload


class PayloadStream(httpx.SyncByteStream):
    def __init__(self, payload, *, interrupt=False):
        self.payload = payload
        self.interrupt = interrupt

    def __iter__(self):
        yield self.payload[:16]
        if self.interrupt:
            raise httpx.ReadTimeout("secret-token must never be recorded")
        yield self.payload[16:]


def http_client(payload, handler=None):
    def respond(request):
        if handler is not None:
            response = handler(request)
            if response is not None:
                return response
        return httpx.Response(200, stream=PayloadStream(payload))
    return httpx.Client(transport=httpx.MockTransport(respond))


class DownloadTests(unittest.TestCase):
    def setUp(self):
        self.store = memory_store()
        self.plan, self.payload = prepare_run(self.store)
        self.scratch = TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.parent = Path(self.scratch.name)
        self.client = http_client(self.payload)
        self.addCleanup(self.client.close)

    def run_download(self, **kwargs):
        return download_ingestion(
            run_id=RUN_ID, store=self.store, client=kwargs.pop("client", self.client),
            temp_dir=self.parent, sleep=lambda _: None, **kwargs,
        )

    def records(self, suffix=".json"):
        return {
            key: json.loads(value)
            for (bucket, key), value in self.store.client.objects.items()
            if "/evidence/attempts/" in key and key.endswith(suffix)
            and not key.endswith(".started.json")
        }

    def test_receives_exact_bytes_checks_destination_and_cleans_local(self):
        source_key = self.store.key(RUN_ID, "source-lock.json")
        plan_key = self.store.key(RUN_ID, "ingestion-plan.json")
        original = [self.store.read_bytes(key) for key in (source_key, plan_key)]
        requests = []
        with http_client(self.payload, lambda request: requests.append(request)) as client:
            result = self.run_download(client=client)
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(result["stage"], "DOWNLOAD_VERIFICATION")
        self.assertEqual(len(requests), 3)
        for request in requests:
            self.assertIn(f"/resolve/{COMMIT}/data/", str(request.url))
            self.assertEqual(request.headers["accept-encoding"], "identity")
        for item in result["files"]:
            self.assertEqual(self.store.read_bytes(item["storage_path"]), self.payload)
            self.assertEqual(item["actual_size_bytes"], len(self.payload))
            self.assertEqual(item["actual_sha256"], hashlib.sha256(self.payload).hexdigest())
            self.assertEqual(item["observed_num_rows"], 2)
            self.assertTrue(item["parquet_footer_readable"])
            self.assertFalse(item["all_rows_scanned"])
        self.assertEqual(len(self.records()), 3)
        self.assertEqual(list(self.parent.iterdir()), [])
        self.assertIsNotNone(self.store.read_optional(self.store.key(RUN_ID, "evidence/file-checks.json")))
        self.assertEqual(original, [self.store.read_bytes(key) for key in (source_key, plan_key)])
        for bucket, key in self.store.client.objects:
            self.assertNotIn("manifest", key)
            self.assertNotIn("handoffs", key)

    def test_resume_rechecks_minio_without_source_network_or_overwrite(self):
        self.run_download()
        before = deepcopy(self.store.client.objects)
        with http_client(self.payload, lambda _: self.fail("Must not download again")) as client:
            result = self.run_download(client=client)
        self.assertEqual(result["status"], "VERIFIED")
        self.assertTrue(all(item["reused"] for item in result["files"]))
        for key, value in before.items():
            self.assertEqual(self.store.client.objects[key], value)
        self.assertEqual(list(self.parent.iterdir()), [])

    def test_timeout_then_retry_keeps_failed_and_successful_attempts(self):
        requests = []
        def handle(request):
            requests.append(request)
            if len(requests) == 1:
                return httpx.Response(200, stream=PayloadStream(self.payload, interrupt=True))
        with http_client(self.payload, handle) as client:
            result = self.run_download(client=client)
        self.assertEqual(result["status"], "VERIFIED")
        records = list(self.records().values())
        self.assertEqual(len(records), 4)
        failure = next(record for record in records if record["status"] == "FAILED")
        self.assertEqual(failure["error_code"], "NETWORK_TIMEOUT")
        self.assertEqual(failure["stage"], "DOWNLOADING")
        self.assertTrue(any(record["attempt"] == 2 and record["status"] == "VERIFIED" for record in records))
        self.assertNotIn("secret-token", json.dumps(records))
        self.assertEqual(list(self.parent.iterdir()), [])

    def test_checksum_failure_uses_persistent_budget_and_keeps_failed_scratch(self):
        calls = []
        bad_payload = b"x" * len(self.payload)
        with http_client(bad_payload, lambda request: calls.append(request)) as client:
            first = self.run_download(client=client)
            second = self.run_download(client=client)
        self.assertEqual(first["status"], "FAILED")
        self.assertEqual(second["status"], "FAILED")
        self.assertEqual(len(calls), 9)
        self.assertEqual(len(self.records()), 9)
        self.assertTrue(all(record["error_code"] == "SHA256_MISMATCH" for record in self.records().values()))
        for item in first["files"]:
            self.assertTrue(Path(item["local_path"]).is_dir())
            self.assertIsNone(self.store.read_optional(item["storage_path"]))
        self.assertIsNone(self.store.read_optional(self.store.key(RUN_ID, "evidence/file-checks.json")))

    def test_upload_failure_reuses_valid_local_file_without_redownloading(self):
        original_put = self.store.client.put_object
        failed = False
        def put(**kwargs):
            nonlocal failed
            if kwargs["Key"].endswith("metadata/metadata.parquet") and not failed:
                failed = True
                raise ReadTimeoutError(endpoint_url="http://minio")
            return original_put(**kwargs)
        requests = []
        with patch.object(self.store.client, "put_object", side_effect=put):
            with http_client(self.payload, lambda request: requests.append(request)) as client:
                result = self.run_download(client=client)
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(len(requests), 3)
        failure = next(record for record in self.records().values() if record["status"] == "FAILED")
        self.assertEqual(failure["stage"], "UPLOADING")

    def test_lost_put_response_reconciles_object_even_when_budget_is_exhausted(self):
        original_put = self.store.client.put_object
        def put(**kwargs):
            result = original_put(**kwargs)
            if kwargs["Key"].endswith(".parquet"):
                raise ReadTimeoutError(endpoint_url="http://minio")
            return result
        self.plan["download_policy"]["max_attempts_per_file"] = 1
        overwrite(self.store, self.store.key(RUN_ID, "ingestion-plan.json"), json.dumps(self.plan).encode())
        with patch.object(self.store.client, "put_object", side_effect=put):
            self.assertEqual(self.run_download()["status"], "FAILED")
        with http_client(self.payload, lambda _: self.fail("PUT was already completed")) as client:
            self.assertEqual(self.run_download(client=client)["status"], "VERIFIED")

    def test_corrupt_existing_object_is_not_overwritten_or_downloaded(self):
        item = self.plan["files"][0]
        overwrite(self.store, item["storage_path"], b"wrong bytes")
        result = self.run_download()
        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["files"][0]["error_code"], "DESTINATION_SIZE_MISMATCH")
        self.assertEqual(self.store.read_bytes(item["storage_path"]), b"wrong bytes")
        self.assertEqual(len([r for r in self.records().values() if r["config"] == "metadata"]), 1)

    def test_upload_destination_bytes_are_measured_independently_of_local(self):
        original_put = self.store.client.put_object
        def corrupt(**kwargs):
            result = original_put(**kwargs)
            if kwargs["Key"].endswith(".parquet"):
                overwrite(self.store, kwargs["Key"], b"x" * len(self.payload))
            return result
        with patch.object(self.store.client, "put_object", side_effect=corrupt):
            result = self.run_download()
        self.assertEqual(result["status"], "FAILED")
        self.assertTrue(all(item["error_code"] == "DESTINATION_SHA256_MISMATCH" for item in result["files"]))
        self.assertIsNone(self.store.read_optional(self.store.key(RUN_ID, "evidence/file-checks.json")))

    def test_interrupted_claim_consumes_attempt_and_resume_uses_next_slot(self):
        raw = self.store.read_bytes(self.store.key(RUN_ID, "ingestion-plan.json"))
        self.store.create_json(self.store.key(RUN_ID, "evidence/attempts/metadata-attempt-001.started.json"), {
            "plan_sha256": hashlib.sha256(raw).hexdigest(), "status": "STARTED",
        })
        result = self.run_download()
        self.assertEqual(result["status"], "VERIFIED")
        record = next(record for record in self.records().values() if record["config"] == "metadata")
        self.assertEqual(record["attempt"], 2)

    def test_rechecks_current_bytes_even_if_successful_check_json_exists(self):
        self.run_download()
        overwrite(self.store, self.plan["files"][0]["storage_path"], b"x" * len(self.payload))
        result = self.run_download()
        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["files"][0]["error_code"], "DESTINATION_SHA256_MISMATCH")

    def test_invalid_parquet_matching_source_hash_is_retained_as_evidence(self):
        store = memory_store()
        plan, payload = prepare_run(store, payload=b"not a parquet file")
        with http_client(payload) as client:
            result = download_ingestion(run_id=RUN_ID, store=store, client=client,
                                        temp_dir=self.parent, sleep=lambda _: None)
        self.assertEqual(result["status"], "FAILED")
        for item in plan["files"]:
            self.assertIsNone(store.read_optional(item["storage_path"]))
            key = store.key(RUN_ID, f"evidence/failed/{item['config']}-attempt-001/payload")
            self.assertEqual(store.read_bytes(key), payload)

    def test_http_auth_failure_is_not_retried_or_logged_with_credentials(self):
        def denied(_):
            return httpx.Response(403, request=httpx.Request("GET", "https://example.invalid/?token=secret"))
        with http_client(self.payload, denied) as client:
            result = self.run_download(client=client)
        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(len(self.records()), 3)
        self.assertTrue(all(item["error_code"] == "HTTP_403" for item in result["files"]))
        self.assertNotIn("token=secret", json.dumps(result))

    def test_plan_tampering_fails_before_source_request_or_local_files(self):
        original = deepcopy(self.plan)
        mutations = [
            lambda p: p.update(source_revision="b" * 40),
            lambda p: p["storage"].update(bucket="other"),
            lambda p: p["files"][0].update(storage_path="runs/other/file.parquet"),
            lambda p: p["download_policy"].update(max_attempts_per_file=True),
            lambda p: p.update(source_metadata=[]),
        ]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                plan = deepcopy(original)
                mutation(plan)
                overwrite(self.store, self.store.key(RUN_ID, "ingestion-plan.json"), json.dumps(plan).encode())
                with self.assertRaises(ValueError):
                    self.run_download()
        self.assertEqual(list(self.parent.iterdir()), [])

    def test_missing_plan_does_not_run_steps_one_or_two(self):
        del self.store.client.objects[self.store.bucket, self.store.key(RUN_ID, "ingestion-plan.json")]
        with self.assertRaises(FileNotFoundError):
            self.run_download()
        self.assertEqual(list(self.parent.iterdir()), [])

    def test_plan_change_during_download_prevents_verified_result(self):
        def change(_):
            overwrite(self.store, self.store.key(RUN_ID, "ingestion-plan.json"), b"{}")
        with http_client(self.payload, change) as client:
            with self.assertRaises(ValueError):
                self.run_download(client=client)
        self.assertIsNone(self.store.read_optional(self.store.key(RUN_ID, "evidence/file-checks.json")))

    def test_parallel_workers_respect_plan_concurrency(self):
        self.plan["download_policy"]["max_concurrent_files"] = 2
        overwrite(self.store, self.store.key(RUN_ID, "ingestion-plan.json"), json.dumps(self.plan).encode())
        active = 0
        maximum = 0
        lock = Lock()
        def measure(*args):
            nonlocal active, maximum
            with lock:
                active += 1
                maximum = max(maximum, active)
            try:
                yield from original_chunks(*args)
            finally:
                with lock:
                    active -= 1
        from bronze.download import _http_chunks as original_chunks
        with patch("bronze.download._http_chunks", side_effect=measure):
            result = self.run_download()
        self.assertEqual(result["status"], "VERIFIED")
        self.assertLessEqual(maximum, 2)

    def test_cli_outputs_report_and_returns_failure_exit_status(self):
        with patch("bronze.download.download_ingestion", return_value={"status": "FAILED"}):
            with redirect_stdout(StringIO()) as out:
                self.assertEqual(main(["--run-id", RUN_ID]), 1)
                self.assertEqual(json.loads(out.getvalue())["status"], "FAILED")
        with patch("bronze.download.download_ingestion", side_effect=ValueError("secret-token")):
            with redirect_stderr(StringIO()) as error, redirect_stdout(StringIO()) as out:
                self.assertEqual(main(["--run-id", RUN_ID]), 1)
                self.assertEqual(out.getvalue(), "")
                self.assertNotIn("secret-token", error.getvalue())


if __name__ == "__main__":
    unittest.main()
