"""Create-only, durable JSON requests. No task retry depends on XCom persistence."""
import json
from collections.abc import Callable

from bronze.storage import Storage

#Dùng để lưu một lần request
class RequestStore:
    def __init__(self, store: Storage):
        self.store = store

    def read(self, key: str) -> dict | None:
        raw = self.store.read_optional(key)
        return None if raw is None else json.loads(raw)

    def get_or_create(self, key: str, factory: Callable[[], dict]) -> dict:
        previous = self.read(key)
        if previous is not None:
            return previous
        document = factory()
        # Conditional PUT selects one winner; every caller reads that winner.
        self.store.create_json(key, document)
        saved = self.read(key)
        if saved is None:
            raise RuntimeError('Published request is missing')
        return saved
