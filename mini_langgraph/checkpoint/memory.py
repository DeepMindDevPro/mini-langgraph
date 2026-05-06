"""In-memory checkpointer for mini-langgraph."""
from __future__ import annotations

import threading
import uuid
from collections import defaultdict
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from mini_langgraph.types import Checkpoint, CheckpointMetadata, CheckpointTuple

from mini_langgraph.checkpoint.base import BaseCheckpointSaver, JsonSerializer

if TYPE_CHECKING:
    pass


class MemorySaver(BaseCheckpointSaver):
    """In-memory checkpointer (thread-safe).

    Stores checkpoints in a thread-safe dictionary. Data is lost on process exit.
    Suitable for development, testing, and single-process scenarios.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._checkpoints: dict[str, dict[str, Any]] = defaultdict(dict)
        self._index: dict[str, list[str]] = defaultdict(list)  # thread_id -> [checkpoint_ids]

    def get(self, config: dict) -> CheckpointTuple | None:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        checkpoint_id = config.get("configurable", {}).get("checkpoint_id")

        with self._lock:
            if checkpoint_id:
                data = self._checkpoints.get(thread_id, {}).get(checkpoint_id)
                if data:
                    return self._deserialize(data, config)
            else:
                # Get latest
                ids = sorted(self._index.get(thread_id, []))
                if ids:
                    data = self._checkpoints.get(thread_id, {}).get(ids[-1])
                    if data:
                        return self._deserialize(data, config)
        return None

    def put(
        self,
        config: dict,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
    ) -> dict:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        checkpoint_id = checkpoint.id or str(uuid.uuid4())

        data = {
            "id": checkpoint_id,
            "checkpoint": checkpoint,
            "metadata": metadata,
            "parent_config_id": metadata.parent_config_id,
        }

        with self._lock:
            self._checkpoints[thread_id][checkpoint_id] = data
            if checkpoint_id not in self._index[thread_id]:
                self._index[thread_id].append(checkpoint_id)

        new_config = dict(config)
        new_config["configurable"] = dict(config.get("configurable", {}))
        new_config["configurable"]["checkpoint_id"] = checkpoint_id
        return new_config

    def list(
        self,
        config: dict,
        limit: int | None = None,
        before: dict | None = None,
    ) -> list[CheckpointTuple]:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        ids = sorted(self._index.get(thread_id, []))

        if before:
            bid = before.get("configurable", {}).get("checkpoint_id")
            if bid:
                ids = [i for i in ids if i < bid]

        if limit:
            ids = ids[-limit:]

        result = []
        with self._lock:
            for cid in ids:
                data = self._checkpoints.get(thread_id, {}).get(cid)
                if data:
                    c = dict(config)
                    c["configurable"] = dict(config.get("configurable", {}))
                    c["configurable"]["checkpoint_id"] = cid
                    result.append(self._deserialize(data, c))
        return result

    def delete(self, config: dict) -> None:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        checkpoint_id = config.get("configurable", {}).get("checkpoint_id")
        if not checkpoint_id:
            return
        with self._lock:
            if thread_id in self._checkpoints:
                self._checkpoints[thread_id].pop(checkpoint_id, None)
            if thread_id in self._index:
                self._index[thread_id] = [i for i in self._index[thread_id] if i != checkpoint_id]

    def _deserialize(self, data: dict, config: dict) -> CheckpointTuple:
        from mini_langgraph.types import Checkpoint, CheckpointMetadata, CheckpointTuple

        parent_config = None
        if data.get("parent_config_id"):
            parent_config = dict(config)
            parent_config["configurable"] = dict(config.get("configurable", {}))
            parent_config["configurable"]["checkpoint_id"] = data["parent_config_id"]

        return CheckpointTuple(
            config=config,
            checkpoint=data["checkpoint"],
            metadata=data["metadata"],
            parent_config=parent_config,
        )


# Alias
InMemorySaver = MemorySaver
