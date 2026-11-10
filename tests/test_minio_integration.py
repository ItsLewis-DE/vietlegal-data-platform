from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Thread
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

import httpx

from bronze.plan import plan_ingestion
from bronze.download import download_ingestion
from bronze.source import pin_source
from bronze.storage import BronzeStore
from tests.test_plan import COMMIT, metadata_response
from tests.test_source import CONFIG
from tests.test_download import prepare_run
from tests.test_plan import RUN_ID


@unittest.skipUnless(os.getenv("BRONZE_TEST_MINIO") == "1", "Set BRONZE_TEST_MINIO=1 for live MinIO tests")
class MinioIntegrationTests(unittest.TestCase):
    def setUp(self):
        base = BronzeStore.from_env()
        self.store = BronzeStore(base.client, bucket=base.bucket, runs_prefix=f"tests/{uuid4().hex}/runs")
        self.keys = []
        self.addCleanup(self.cleanup_objects)

    def cleanup_objects(self):
        for key in self.keys:
            self.store.client.delete_object(Bucket=self.store.bucket, Key=key)

    def test_source_plan_and_resume_using_real_object_storage(self):
        source_key = self.store.key("integration", "source-lock.json")
        plan_key = self.store.key("integration", "ingestion-plan.json")
        self.keys.extend([source_key, plan_key])
        api = Mock(dataset_info=Mock(return_value=SimpleNamespace(sha=COMMIT)))
        source = pin_source(CONFIG, run_id="integration", store=self.store, api=api)
        raw_source = self.store.read_bytes(source_key)
        api.dataset_info.return_value = metadata_response()
        plan = plan_ingestion(run_id="integration", store=self.store, api=api)
        raw_plan = self.store.read_bytes(plan_key)
        self.assertEqual(plan["source_lock_sha256"], hashlib.sha256(raw_source).hexdigest())
        self.assertEqual(json.loads(raw_plan), plan)
        api.dataset_info.side_effect = AssertionError("Resume must not query Hugging Face")
        self.assertEqual(pin_source(CONFIG, run_id="integration", store=self.store, api=api), source)
        self.assertEqual(plan_ingestion(run_id="integration", store=self.store, api=api), plan)
        self.assertEqual(self.store.read_bytes(source_key), raw_source)
        self.assertEqual(self.store.read_bytes(plan_key), raw_plan)
        self.assertFalse(self.store.create_json(source_key, {"overwrite": True}))
        self.assertEqual(self.store.read_bytes(source_key), raw_source)

    def test_real_concurrent_conditional_puts_have_one_winner(self):
        key = self.store.key("concurrent", "probe.json")
        self.keys.append(key)
        barrier = Barrier(2)
        def write(value):
            barrier.wait(timeout=5)
            return self.store.create_json(key, {"value": value})
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = list(workers.map(write, [1, 2]))
        self.assertEqual(sorted(results), [False, True])
        self.assertIn(json.loads(self.store.read_bytes(key))["value"], [1, 2])

    def test_conditional_binary_upload_has_one_winner(self):
        key = self.store.key("binary", "payload.parquet")
        self.keys.append(key)
        barrier = Barrier(2)
        with TemporaryDirectory() as directory:
            paths = [Path(directory) / name for name in ("a", "b")]
            for path in paths:
                path.write_bytes(path.name.encode() * (1024 * 1024 + 123))
            def write(path):
                barrier.wait(timeout=5)
                return self.store.create_file(key, path)
            with ThreadPoolExecutor(max_workers=2) as workers:
                results = list(workers.map(write, paths))
            self.assertEqual(sorted(results), [False, True])
            self.assertIn(self.store.read_bytes(key), [path.read_bytes() for path in paths])

    def test_download_with_real_http_redirects_and_real_minio(self):
        plan, payload = prepare_run(self.store)
        requests = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                requests.append(self.path)
                if self.path.startswith("/resolve/"):
                    self.send_response(307)
                    self.send_header("Location", "/payload")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with TemporaryDirectory() as directory, httpx.Client(trust_env=False) as client:
                def url(**kwargs):
                    self.assertEqual(kwargs["revision"], COMMIT)
                    return f"http://127.0.0.1:{server.server_port}/resolve/{kwargs['filename']}"
                with patch("bronze.download.hf_hub_url", side_effect=url):
                    result = download_ingestion(run_id=RUN_ID, store=self.store, client=client,
                                                temp_dir=Path(directory))
                    self.assertEqual(result["status"], "VERIFIED")
                    request_count = len(requests)
                    again = download_ingestion(run_id=RUN_ID, store=self.store, client=client,
                                               temp_dir=Path(directory))
                    self.assertEqual(again["status"], "VERIFIED")
                    self.assertEqual(len(requests), request_count)
                self.assertEqual(list(Path(directory).iterdir()), [])
                for item in plan["files"]:
                    self.assertEqual(self.store.read_bytes(item["storage_path"]), payload)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
            prefix = self.store.key(RUN_ID, "source-lock.json").rsplit("/", 1)[0] + "/"
            for page in self.store.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.store.bucket, Prefix=prefix,
            ):
                self.keys.extend(item["Key"] for item in page.get("Contents", []))


if __name__ == "__main__":
    unittest.main()
