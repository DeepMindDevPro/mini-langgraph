"""Base store interface for mini-langgraph."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    pass


@dataclass
class StoredValue:
    """A value stored in the Store."""

    value: Any
    created_at: float | None = None
    updated_at: float | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class BaseStore(ABC):
    """Abstract base class for long-term memory (Store).

    Provides cross-session key-value storage. Unlike Checkpoints which are
    step-by-step snapshots, Store is for persistent data that survives across
    runs and conversations.
    """

    @abstractmethod
    def get(self, namespace: tuple[str, ...], key: str) -> StoredValue | None:
        """Get a value by namespace and key."""

    @abstractmethod
    def set(
        self,
        namespace: tuple[str, ...],
        key: str,
        value: Any,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Set a value by namespace and key."""

    @abstractmethod
    def delete(self, namespace: tuple[str, ...], key: str) -> bool:
        """Delete a value. Returns True if it existed."""

    @abstractmethod
    def search(
        self,
        namespace: tuple[str, ...],
        query: str | None = None,
        limit: int = 10,
    ) -> list[tuple[str, StoredValue]]:
        """Search for values in a namespace.

        The base implementation does exact key matching. Subclasses can
        override for full-text or vector search.
        """

    def list(
        self,
        namespace: tuple[str, ...],
        limit: int = 100,
        offset: int = 0,
    ) -> list[tuple[str, StoredValue]]:
        """List all keys in a namespace (base implementation uses search)."""
        return self.search(namespace=namespace, limit=limit)
