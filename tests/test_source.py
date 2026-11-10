from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from botocore.exceptions import EndpointConnectionError
import httpx
import yaml

from bronze.source import SourceConfig, load_config, main, pin_source
from tests.support import memory_store, overwrite


COMMIT_A = "8977887f17be2defae4c5171d55562e1cde7d695"
COMMIT_B = "b" * 40
CONFIG = SourceConfig(
    repo_id="th1nhng0/vietnamese-legal-documents",
    repo_type="dataset",
    source_revision="main",
    scope="current_v1",
    configs=("metadata", "content", "relationships"),
)


class SourcePinningTests(unittest.TestCase):
    def setUp(self):
        self.store = memory_store()
        self.record_key = self.store.key("run-test", "source-lock.json")
        self.api = Mock()
        self.api.dataset_info.return_value = SimpleNamespace(sha=COMMIT_A)

    def pin(self, config=CONFIG, run_id="run-test"):
        return pin_source(config, run_id=run_id, store=self.store, api=self.api)

    def test_resolve_and_publish_to_minio(self):
        with patch("pathlib.Path.mkdir", side_effect=AssertionError("No local run directory")):
            record = self.pin()
        self.api.dataset_info.assert_called_once_with(
            repo_id=CONFIG.repo_id, revision="main", expand=["sha"], timeout=30
        )
        self.assertEqual(record["requested_revision"], "main")
        self.assertEqual(record["source_revision"], COMMIT_A)
        self.assertEqual(record["status"], "SOURCE_PINNED")
        self.assertTrue(record["resolved_at"].endswith("+00:00"))
        self.assertEqual(json.loads(self.store.read_bytes(self.record_key)), record)
        self.assertEqual(list(self.store.client.objects), [("bronze", self.record_key)])

    def test_resume_keeps_commit_and_timestamp_when_main_moves(self):
        first = self.pin()
        original = self.store.read_bytes(self.record_key)
        self.api.dataset_info.return_value = SimpleNamespace(sha=COMMIT_B)
        self.assertEqual(self.pin(), first)
        self.assertEqual(self.store.read_bytes(self.record_key), original)
        self.api.dataset_info.assert_called_once()
        self.assertEqual(self.pin(run_id="run-new")["source_revision"], COMMIT_B)

    def test_pinned_revision_is_checked_at_source(self):
        record = self.pin(replace(CONFIG, source_revision=COMMIT_A))
        self.assertEqual(record["source_revision"], COMMIT_A)
        self.assertEqual(self.api.dataset_info.call_args.kwargs["revision"], COMMIT_A)

    def test_reject_unexpected_commit_for_pinned_revision(self):
        self.api.dataset_info.return_value = SimpleNamespace(sha=COMMIT_B)
        with self.assertRaises(ValueError):
            self.pin(replace(CONFIG, source_revision=COMMIT_A))
        self.assertIsNone(self.store.read_optional(self.record_key))

    def test_resume_rejects_changed_configuration(self):
        self.pin()
        for changes in (
            {"repo_id": "other/repository"},
            {"source_revision": "other-branch"},
            {"source_revision": COMMIT_A},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.pin(replace(CONFIG, **changes))
        self.api.dataset_info.assert_called_once()

    def test_corrupt_record_is_not_replaced_or_resolved_again(self):
        self.pin()
        for payload in (b"{broken", b"[]", b'{"source_revision": "main"}'):
            with self.subTest(payload=payload):
                overwrite(self.store, self.record_key, payload)
                with self.assertRaises(ValueError):
                    self.pin()
                self.assertEqual(self.store.read_bytes(self.record_key), payload)
        self.api.dataset_info.assert_called_once()

    def test_network_failure_does_not_publish_and_can_be_retried(self):
        self.api.dataset_info.side_effect = httpx.ConnectError("offline")
        with self.assertRaises(httpx.ConnectError):
            self.pin()
        self.assertIsNone(self.store.read_optional(self.record_key))
        self.api.dataset_info.side_effect = None
        self.assertEqual(self.pin()["source_revision"], COMMIT_A)

    def test_minio_failure_does_not_fall_back_to_local(self):
        with patch.object(self.store.client, "put_object", side_effect=EndpointConnectionError(endpoint_url="http://minio")):
            with self.assertRaises(EndpointConnectionError):
                self.pin()
        self.assertEqual(self.store.client.objects, {})
        self.assertEqual(self.pin()["source_revision"], COMMIT_A)

    def test_invalid_source_response_is_not_published(self):
        for sha in (None, "main", "abc123", 42):
            with self.subTest(sha=sha):
                self.api.dataset_info.return_value = SimpleNamespace(sha=sha)
                with self.assertRaises(ValueError):
                    self.pin()
                self.assertIsNone(self.store.read_optional(self.record_key))

    def test_run_id_cannot_escape_prefix(self):
        for run_id in ("../escape", "/tmp/escape", "", ".", "a/b", "a" * 129):
            with self.subTest(run_id=run_id), self.assertRaises(ValueError):
                self.pin(run_id=run_id)
        self.api.dataset_info.assert_not_called()
        self.assertEqual(self.store.client.objects, {})

    def test_concurrent_workers_return_one_winning_commit(self):
        barrier = Barrier(2)
        def resolve(commit):
            def respond(**kwargs):
                barrier.wait(timeout=5)
                return SimpleNamespace(sha=commit)
            return Mock(dataset_info=Mock(side_effect=respond))
        clients = [resolve(COMMIT_A), resolve(COMMIT_B)]
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = list(workers.map(
                lambda client: pin_source(CONFIG, run_id="run-test", store=self.store, api=client), clients
            ))
        self.assertEqual(results[0], results[1])
        self.assertIn(results[0]["source_revision"], [COMMIT_A, COMMIT_B])
        self.assertEqual(len(self.store.client.objects), 1)


class ConfigAndCliTests(unittest.TestCase):
    def test_sample_configuration(self):
        data = yaml.safe_load(Path("configs/bronze-source.yaml").read_text())
        config = load_config(Path("configs/bronze-source.yaml"))
        self.assertEqual(config.source_revision, data["source_revision"])
        self.assertEqual(config.configs, CONFIG.configs)

    def test_bad_yaml_shape_and_scope(self):
        valid = yaml.safe_load(Path("configs/bronze-source.yaml").read_text())
        for data in (
            None, [], {**valid, "typo": True}, {**valid, "configs": "metadata"},
            {**valid, "repo_type": "model"}, {**valid, "scope": "legacy"},
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                SourceConfig.from_mapping(data)

    def test_cli_outputs_record_and_reuses_it(self):
        store = memory_store()
        with patch("bronze.source.BronzeStore.from_env", return_value=store):
            with patch("bronze.source.HfApi") as factory, redirect_stdout(StringIO()) as output:
                factory.return_value.dataset_info.return_value = SimpleNamespace(sha=COMMIT_A)
                self.assertEqual(main(["--run-id", "cli-test"]), 0)
                self.assertEqual(json.loads(output.getvalue())["source_revision"], COMMIT_A)
            with patch("bronze.source.HfApi") as factory, redirect_stdout(StringIO()):
                self.assertEqual(main(["--run-id", "cli-test"]), 0)
                factory.assert_not_called()

    def test_cli_reports_failure_without_success_output(self):
        with redirect_stderr(StringIO()) as error, redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["--config", "/nonexistent/bronze-source.yaml"]), 1)
            self.assertIn("Không chốt được nguồn", error.getvalue())
            self.assertEqual(output.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
