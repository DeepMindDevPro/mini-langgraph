from __future__ import annotations
import threading
import time
from typing import Any
from mini_langgraph.store.base import BaseStore, StoredValue

class InMemoryStore(BaseStore):
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._data: dict[tuple[str, ...], dict[str, StoredValue]] = {}

    def get(self, namespace: tuple[str, ...], key: str) -> StoredValue | None:
        with self._lock:
            return self._data.get(namespace, {}).get(key)

    def set(self, namespace: tuple[str, ...], key: str, value: Any, metadata: dict[str, Any] | None = None) -> None:
        now = time.time()
        with self._lock:
            if namespace not in self._data:
                self._data[namespace] = {}
            existing = self._data[namespace].get(key)
            self._data[namespace][key] = StoredValue(
                value=value,
                created_at=existing.created_at if existing else now,
                updated_at=now,
                metadata=metadata or {},
            )

    def delete(self, namespace: tuple[str, ...], key: str) -> bool:
        with self._lock:
            if namespace in self._data and key in self._data[namespace]:
                del self._data[namespace][key]
                return True
            return False

    def search(self, namespace: tuple[str, ...], query: str | None = None, limit: int = 10) -> list[tuple[str, StoredValue]]:
        with self._lock:
            items = self._data.get(namespace, {})
            result = [(k, v) for k, v in items.items() if query is None or query.lower() in k.lower()]
            return sorted(result, key=lambda x: x[1].updated_at or 0)[:limit]
