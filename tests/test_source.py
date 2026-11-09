from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import httpx
import yaml

from bronze.source import SourceConfig, load_config, main, pin_source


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
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.runs_dir = Path(self.temporary.name)
        self.api = Mock()
        self.api.dataset_info.return_value = SimpleNamespace(sha=COMMIT_A)

    def pin(self, config=CONFIG, run_id="run-test"):
        return pin_source(config, run_id=run_id, runs_dir=self.runs_dir, api=self.api)

    def test_resolve_main_and_persist_real_commit(self):
        record = self.pin()
        self.api.dataset_info.assert_called_once_with(
            repo_id=CONFIG.repo_id, revision="main", expand=["sha"], timeout=30
        )
        self.assertEqual(record["requested_revision"], "main")
        self.assertEqual(record["source_revision"], COMMIT_A)
        self.assertEqual(record["status"], "SOURCE_PINNED")
        self.assertTrue(record["resolved_at"].endswith("+00:00"))
        saved = self.runs_dir / "run-test/source-lock.json"
        self.assertEqual(json.loads(saved.read_text()), record)
        self.assertEqual(
            {p.name for p in saved.parent.iterdir()}, {"source-lock.json", ".source.lock"}
        )

    def test_resume_keeps_commit_and_timestamp_when_main_moves(self):
        first = self.pin()
        saved = self.runs_dir / "run-test/source-lock.json"
        original_bytes = saved.read_bytes()
        self.api.dataset_info.return_value = SimpleNamespace(sha=COMMIT_B)
        self.assertEqual(self.pin(), first)
        self.assertEqual(saved.read_bytes(), original_bytes)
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
        self.assertFalse((self.runs_dir / "run-test/source-lock.json").exists())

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
        saved = self.runs_dir / "run-test/source-lock.json"
        for payload in ("{broken", "[]", '{"source_revision": "main"}'):
            with self.subTest(payload=payload):
                saved.write_text(payload)
                with self.assertRaises(ValueError):
                    self.pin()
                self.assertEqual(saved.read_text(), payload)
        self.api.dataset_info.assert_called_once()

    def test_network_failure_does_not_publish_and_can_be_retried(self):
        self.api.dataset_info.side_effect = httpx.ConnectError("offline")
        with self.assertRaises(httpx.ConnectError):
            self.pin()
        self.assertFalse((self.runs_dir / "run-test/source-lock.json").exists())
        self.api.dataset_info.side_effect = None
        self.assertEqual(self.pin()["source_revision"], COMMIT_A)

    def test_invalid_source_response_is_not_published(self):
        for sha in (None, "main", "abc123", 42):
            with self.subTest(sha=sha):
                self.api.dataset_info.return_value = SimpleNamespace(sha=sha)
                with self.assertRaises(ValueError):
                    self.pin()
                self.assertFalse((self.runs_dir / "run-test/source-lock.json").exists())

    def test_scope_validation_happens_before_network_or_run_creation(self):
        for changes in (
            {"repo_type": "model"},
            {"scope": "legacy"},
            {"configs": ("metadata", "content")},
            {"configs": ("metadata", "metadata", "content")},
            {"source_revision": ""},
            {"repo_id": "bad repo id"},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.pin(replace(CONFIG, **changes))
        self.api.dataset_info.assert_not_called()
        self.assertEqual(list(self.runs_dir.iterdir()), [])

    def test_run_id_cannot_escape_runs_directory(self):
        for run_id in ("../escape", "/tmp/escape", "", ".", "a/b", "a" * 129):
            with self.subTest(run_id=run_id), self.assertRaises(ValueError):
                self.pin(run_id=run_id)
        self.api.dataset_info.assert_not_called()

    def test_concurrent_workers_share_one_resolution(self):
        # Separate flock handles serialize workers before any source request.
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = list(workers.map(lambda _: self.pin(), range(2)))
        self.assertEqual(results[0], results[1])
        self.api.dataset_info.assert_called_once()

    def test_interrupted_publication_can_retry_without_partial_record(self):
        with patch("bronze.source.os.replace", side_effect=OSError("write failed")):
            with self.assertRaises(OSError):
                self.pin()
        run_dir = self.runs_dir / "run-test"
        self.assertFalse((run_dir / "source-lock.json").exists())
        self.assertEqual(list(run_dir.glob("*.tmp")), [])
        self.assertEqual(self.pin()["source_revision"], COMMIT_A)


class ConfigAndCliTests(unittest.TestCase):
    def test_sample_configuration(self):
        config = load_config(Path("configs/bronze-source.yaml"))
        self.assertEqual(config.source_revision, COMMIT_A)
        self.assertEqual(config.configs, CONFIG.configs)

    def test_bad_yaml_shape_and_unknown_fields(self):
        valid = yaml.safe_load(Path("configs/bronze-source.yaml").read_text())
        for data in (None, [], {**valid, "typo": True}, {**valid, "configs": "metadata"}):
            with self.subTest(data=data), self.assertRaises(ValueError):
                SourceConfig.from_mapping(data)

    def test_cli_outputs_record_and_reuses_it(self):
        with tempfile.TemporaryDirectory() as directory:
            args = ["--run-id", "cli-test", "--runs-dir", directory]
            with patch("bronze.source.HfApi") as factory, redirect_stdout(StringIO()) as output:
                factory.return_value.dataset_info.return_value = SimpleNamespace(sha=COMMIT_A)
                self.assertEqual(main(args), 0)
                record = json.loads(output.getvalue())
                self.assertEqual(record["source_revision"], COMMIT_A)
            with patch("bronze.source.HfApi") as factory, redirect_stdout(StringIO()):
                self.assertEqual(main(args), 0)
                factory.assert_not_called()

    def test_cli_reports_failure_without_success_output(self):
        with redirect_stderr(StringIO()) as error, redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["--config", "/nonexistent/bronze-source.yaml"]), 1)
            self.assertIn("Không chốt được nguồn", error.getvalue())
            self.assertEqual(output.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
