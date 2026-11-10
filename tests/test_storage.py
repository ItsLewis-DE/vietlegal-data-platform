from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
import unittest

from botocore.exceptions import ClientError
from botocore.stub import Stubber
import boto3

from bronze.storage import BronzeStore
from tests.support import memory_store


def client_error(code):
    return ClientError({"Error": {"Code": code}}, "PutObject")


class StorageTests(unittest.TestCase):
    def test_binary_reads_are_bounded_and_close_on_early_stop(self):
        body = BytesIO(b"abcdefgh")
        client = Mock(get_object=Mock(return_value={"Body": body}))
        chunks = BronzeStore(client).iter_bytes("payload", chunk_size=3)
        self.assertEqual(next(chunks), b"abc")
        chunks.close()
        self.assertTrue(body.closed)

    def test_binary_upload_rewinds_after_conditional_conflict(self):
        client = Mock()
        received = []
        def upload(**kwargs):
            self.assertEqual(kwargs["IfNoneMatch"], "*")
            self.assertEqual(kwargs["ContentLength"], 7)
            received.append(kwargs["Body"].read())
            if len(received) == 1:
                raise client_error("ConditionalRequestConflict")
            return {}
        client.put_object.side_effect = upload
        with TemporaryDirectory() as directory:
            path = Path(directory) / "payload"
            path.write_bytes(b"payload")
            self.assertTrue(BronzeStore(client).create_file("payload", path))
        self.assertEqual(received, [b"payload", b"payload"])

    def test_s3_request_serializes_utf8_and_uses_conditional_put(self):
        client = boto3.client("s3", aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
        store = BronzeStore(client)
        document = {"title": "Văn bản pháp luật"}
        expected = (json.dumps(document, ensure_ascii=False, indent=2) + "\n").encode()
        with Stubber(client) as stubber:
            stubber.add_response("put_object", {}, {
                "Bucket": "bronze", "Key": "runs/a/source-lock.json", "Body": expected,
                "ContentType": "application/json; charset=utf-8", "IfNoneMatch": "*",
            })
            self.assertTrue(store.create_json("runs/a/source-lock.json", document))
            stubber.assert_no_pending_responses()

    def test_existing_object_is_never_overwritten(self):
        store = memory_store()
        self.assertTrue(store.create_json("record.json", {"value": 1}))
        original = store.read_bytes("record.json")
        self.assertFalse(store.create_json("record.json", {"value": 2}))
        self.assertEqual(store.read_bytes("record.json"), original)

    def test_missing_object_is_distinct_from_missing_bucket_or_access_denied(self):
        client = Mock()
        store = BronzeStore(client)
        client.get_object.side_effect = client_error("NoSuchKey")
        self.assertIsNone(store.read_optional("missing"))
        for code in ("NoSuchBucket", "AccessDenied", "InternalError"):
            with self.subTest(code=code):
                client.get_object.side_effect = client_error(code)
                with self.assertRaises(ClientError):
                    store.read_optional("missing")

    def test_body_is_closed_after_read(self):
        body = BytesIO(b'{"value": 1}')
        client = Mock(get_object=Mock(return_value={"Body": body}))
        self.assertEqual(BronzeStore(client).read_bytes("record"), b'{"value": 1}')
        self.assertTrue(body.closed)

    def test_conditional_conflict_retries_are_bounded(self):
        client = Mock()
        store = BronzeStore(client)
        client.put_object.side_effect = [client_error("ConditionalRequestConflict"), {}]
        self.assertTrue(store.create_json("record", {}))
        self.assertEqual(client.put_object.call_count, 2)
        client.put_object.reset_mock()
        client.put_object.side_effect = client_error("ConditionalRequestConflict")
        with self.assertRaises(ClientError):
            store.create_json("record", {})
        self.assertEqual(client.put_object.call_count, 3)

    def test_unsupported_conditional_writes_do_not_fall_back(self):
        client = Mock()
        client.put_object.side_effect = client_error("NotImplemented")
        with self.assertRaises(ClientError):
            BronzeStore(client).create_json("record", {})
        client.put_object.assert_called_once()
        self.assertEqual(client.put_object.call_args.kwargs["IfNoneMatch"], "*")

    def test_environment_config_supports_compose_credentials_and_custom_endpoint(self):
        environment = {
            "MINIO_ROOT_USER": "test-user", "MINIO_ROOT_PASSWORD": "test-password",
            "MINIO_API_PORT": "19000", "MINIO_BUCKET": "bronze", "MINIO_RUNS_PREFIX": "pipeline/runs",
        }
        with patch.dict("os.environ", environment, clear=True), patch("bronze.storage.load_dotenv"), patch("bronze.storage.boto3.client") as factory:
            store = BronzeStore.from_env()
            self.assertEqual(factory.call_args.kwargs["endpoint_url"], "http://localhost:19000")
            self.assertEqual(store.key("a", "source-lock.json"), "pipeline/runs/a/source-lock.json")
            self.assertEqual(factory.call_args.kwargs["aws_access_key_id"], "test-user")
        environment.update({"MINIO_ENDPOINT": "https://minio.example", "MINIO_ACCESS_KEY": "application", "MINIO_SECRET_KEY": "application-secret"})
        with patch.dict("os.environ", environment, clear=True), patch("bronze.storage.load_dotenv"), patch("bronze.storage.boto3.client") as factory:
            BronzeStore.from_env()
            self.assertEqual(factory.call_args.kwargs["endpoint_url"], "https://minio.example")
            self.assertEqual(factory.call_args.kwargs["aws_access_key_id"], "application")

    def test_missing_credentials_and_invalid_keys_fail_early(self):
        with patch.dict("os.environ", {}, clear=True), patch("bronze.storage.load_dotenv"):
            with self.assertRaises(ValueError):
                BronzeStore.from_env()
        store = memory_store()
        for run_id, path in (("../x", "source.json"), ("a", "../source.json"), ("a", "/source.json")):
            with self.subTest(run_id=run_id, path=path), self.assertRaises(ValueError):
                store.key(run_id, path)

    def test_application_credentials_must_be_configured_as_a_pair(self):
        environment = {
            "MINIO_ACCESS_KEY": "application", "MINIO_ROOT_USER": "root",
            "MINIO_ROOT_PASSWORD": "root-password",
        }
        with patch.dict("os.environ", environment, clear=True), patch("bronze.storage.load_dotenv"):
            with self.assertRaisesRegex(ValueError, "cùng lúc"):
                BronzeStore.from_env()


if __name__ == "__main__":
    unittest.main()
