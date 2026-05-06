from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from mini_langgraph.types import PendingWrite

@dataclass
class ChannelWrite:
    """Collects writes from a node execution and prepares them for commit."""
    writes: list[PendingWrite]

    @classmethod
    def from_writes(cls, writes: list[tuple[str, Any, str]]) -> ChannelWrite:
        return cls([PendingWrite(channel=k, value=v, tag=t) for k, v, t in writes])

    def __iter__(self):
        return iter(self.writes)
