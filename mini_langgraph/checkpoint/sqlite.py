from __future__ import annotations
import json
import sqlite3
import threading
import uuid
from collections.abc import Sequence
from contextlib import contextmanager
from typing import Any

from mini_langgraph.checkpoint.base import BaseCheckpointSaver

class SqliteSaver(BaseCheckpointSaver):
    def __init__(self, db_path: str = ":memory:", isolation_level: str | None = "DEFERRED"):
        self.db_path = db_path
        self.isolation_level = isolation_level
        self._local = threading.local()
        self._init_db()

    @contextmanager
    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.db_path, isolation_level=self.isolation_level, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.row_factory = sqlite3.Row
            self._local.conn = conn
        try:
            yield conn
        except Exception:
            conn.rollback()
            raise

    def _init_db(self) -> None:
        with self._conn() as conn:
            conn.execute("CREATE TABLE IF NOT EXISTS checkpoints (thread_id TEXT NOT NULL, checkpoint_id TEXT NOT NULL, parent_checkpoint_id TEXT, checkpoint_data TEXT NOT NULL, metadata_data TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY (thread_id, checkpoint_id))")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_checkpoints_thread ON checkpoints(thread_id, created_at DESC)")

    def get(self, config: dict) -> Any:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        checkpoint_id = config.get("configurable", {}).get("checkpoint_id")
        with self._conn() as conn:
            if checkpoint_id:
                row = conn.execute("SELECT * FROM checkpoints WHERE thread_id=? AND checkpoint_id=?", (thread_id, checkpoint_id)).fetchone()
            else:
                row = conn.execute("SELECT * FROM checkpoints WHERE thread_id=? ORDER BY created_at DESC LIMIT 1", (thread_id,)).fetchone()
            if not row:
                return None
            return self._row_to_tuple(row, config)

    def put(self, config: dict, checkpoint: Any, metadata: Any) -> dict:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        checkpoint_id = checkpoint.id or str(uuid.uuid4())
        parent_id = metadata.parent_config_id
        checkpoint_data = json.dumps({"id": checkpoint_id, "channels": checkpoint.channels, "versions": checkpoint.versions, "pending_writes": [(pw.channel, pw.value, pw.tag) for pw in checkpoint.pending_writes]})
        metadata_data = json.dumps({"source": metadata.source, "step": metadata.step, "writes": metadata.writes, "parent_config_id": metadata.parent_config_id, "interrupts": metadata.interrutps, "ns": metadata.ns})
        with self._conn() as conn:
            conn.execute("INSERT OR REPLACE INTO checkpoints (thread_id, checkpoint_id, parent_checkpoint_id, checkpoint_data, metadata_data, created_at) VALUES (?, ?, ?, ?, ?, ?)", (thread_id, checkpoint_id, parent_id, checkpoint_data, metadata_data, 0))
        new_config = dict(config)
        new_config["configurable"] = dict(config.get("configurable", {}))
        new_config["configurable"]["checkpoint_id"] = checkpoint_id
        return new_config

    def list(self, config: dict, limit: int | None = None, before: dict | None = None) -> list:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        before_id = before.get("configurable", {}).get("checkpoint_id") if before else None
        with self._conn() as conn:
            if before_id:
                rows = conn.execute("SELECT * FROM checkpoints WHERE thread_id=? AND checkpoint_id < ? ORDER BY created_at DESC LIMIT ?", (thread_id, before_id, limit or 100)).fetchall()
            else:
                rows = conn.execute("SELECT * FROM checkpoints WHERE thread_id=? ORDER BY created_at DESC LIMIT ?", (thread_id, limit or 100)).fetchall()
        result = []
        for row in rows:
            c = dict(config)
            c["configurable"] = dict(config.get("configurable", {}))
            c["configurable"]["checkpoint_id"] = row["checkpoint_id"]
            result.append(self._row_to_tuple(row, c))
        return result

    def delete(self, config: dict) -> None:
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        checkpoint_id = config.get("configurable", {}).get("checkpoint_id")
        if not checkpoint_id:
            return
        with self._conn() as conn:
            conn.execute("DELETE FROM checkpoints WHERE thread_id=? AND checkpoint_id=?", (thread_id, checkpoint_id))

    def _row_to_tuple(self, row: sqlite3.Row, config: dict) -> Any:
        from mini_langgraph.types import Checkpoint, CheckpointMetadata, CheckpointTuple, PendingWrite
        cdata = json.loads(row["checkpoint_data"])
        mdata = json.loads(row["metadata_data"])
        checkpoint = Checkpoint(id=cdata["id"], channels=cdata["channels"], versions=cdata["versions"], pending_writes=tuple(PendingWrite(channel=c, value=v, tag=t) for c, v, t in cdata.get("pending_writes", [])))
        metadata = CheckpointMetadata(source=mdata["source"], step=mdata["step"], writes=mdata["writes"], parent_config_id=mdata["parent_config_id"], interrutps=tuple(mdata["interrupts"]), ns=tuple(mdata["ns"]))
        parent_config = None
        if row["parent_checkpoint_id"]:
            parent_config = dict(config)
            parent_config["configurable"] = dict(config.get("configurable", {}))
            parent_config["configurable"]["checkpoint_id"] = row["parent_checkpoint_id"]
        return CheckpointTuple(config=config, checkpoint=checkpoint, metadata=metadata, parent_config=parent_config)

    def shutdown(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn:
            conn.close()
            self._local.conn = None
