from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from threading import Barrier
from types import SimpleNamespace
import unittest
from unittest.mock import Mock
from uuid import uuid4

from bronze.plan import plan_ingestion
from bronze.source import pin_source
from bronze.storage import BronzeStore
from tests.test_plan import COMMIT, metadata_response
from tests.test_source import CONFIG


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


if __name__ == "__main__":
    unittest.main()
