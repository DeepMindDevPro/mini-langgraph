"""Base checkpoint interface for mini-langgraph."""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from mini_langgraph.types import Checkpoint, CheckpointMetadata, CheckpointTuple, PendingWrite

if TYPE_CHECKING:
    pass


class BaseCheckpointSaver(ABC):
    """Abstract base class for checkpoint persistence.

    A checkpointer saves and loads checkpoints for durable execution,
    enabling:断点续跑 (resume from crash), 人在回路 (interrupt + resume),
    时间旅行 (inspect past checkpoints).
    """

    @abstractmethod
    def get(self, config: dict) -> CheckpointTuple | None:
        """Get the latest checkpoint for a given config (thread_id, etc.)."""

    @abstractmethod
    def put(
        self,
        config: dict,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
    ) -> dict:
        """Save a checkpoint. Returns the new config (with updated checkpoint ID)."""

    def get_next_version(self, channel_names: list[str], config: dict) -> int:
        """Get the next version number for each channel.

        Subclasses can override to provide persistent version tracking.
        Default: 0-based incremental per channel within the thread.
        """
        return 0

    def list(
        self,
        config: dict,
        limit: int | None = None,
        before: dict | None = None,
    ) -> list[CheckpointTuple]:
        """List checkpoints for a thread, optionally filtered and limited."""
        raise NotImplementedError("list() not implemented for this checkpointer")

    def delete(self, config: dict) -> None:
        """Delete a checkpoint."""
        raise NotImplementedError("delete() not implemented for this checkpointer")

    def shutdown(self) -> None:
        """Clean up resources (file handles, connections, etc.)."""
        pass


# ---------------------------------------------------------------------------
# Simple JSON serializer (no third-party dependencies)
# ---------------------------------------------------------------------------


class JsonSerializer:
    """Simple JSON serializer for checkpoints.

    Uses Python's built-in json module. For production, consider using
    msgpack or pickle with the appropriate checkpointer.
    """

    @staticmethod
    def serialize(data: Any) -> bytes:
        def default(o: Any) -> Any:
            from uuid import UUID
            if isinstance(o, UUID):
                return {"__type__": "UUID", "value": str(o)}
            if isinstance(o, (set, frozenset)):
                return {"__type__": "set", "values": list(o)}
            if isinstance(o, bytes):
                return {"__type__": "bytes", "value": o.hex()}
            raise TypeError(f"Object of type {type(o).__name__} is not JSON serializable")

        return json.dumps(data, default=default, sort_keys=True).encode("utf-8")

    @staticmethod
    def deserialize(data: bytes) -> Any:
        def object_hook(o: dict) -> Any:
            if o.get("__type__") == "UUID":
                import uuid
                return uuid.UUID(o["value"])
            if o.get("__type__") == "set":
                return set(o["values"])
            if o.get("__type__") == "bytes":
                return bytes.fromhex(o["value"])
            return o

        return json.loads(data.decode("utf-8"), object_hook=object_hook)
