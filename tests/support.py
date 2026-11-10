from io import BytesIO
from threading import Lock

from botocore.exceptions import ClientError

from bronze.storage import BronzeStore


class MemoryS3:
    """In-memory S3 test double; conditional PUTs are also tested on real MinIO."""

    def __init__(self):
        self.objects = {}
        self.lock = Lock()

    def get_object(self, *, Bucket, Key):
        with self.lock:
            if (Bucket, Key) not in self.objects:
                raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
            return {"Body": BytesIO(self.objects[Bucket, Key])}

    def put_object(self, *, Bucket, Key, Body, ContentType, IfNoneMatch, ContentLength=None):
        assert IfNoneMatch == "*"
        with self.lock:
            if (Bucket, Key) in self.objects:
                raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
            self.objects[Bucket, Key] = Body.read() if hasattr(Body, "read") else Body
        return {}


def memory_store():
    return BronzeStore(MemoryS3())


def overwrite(store, key, payload):
    """Simulate external corruption, bypassing the production no-overwrite API."""
    store.client.objects[store.bucket, key] = payload
