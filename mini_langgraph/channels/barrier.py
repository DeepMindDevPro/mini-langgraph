"""NamedBarrierValue channel for mini-langgraph."""
from __future__ import annotations

from typing import Any, TypeVar

from mini_langgraph.channels.base import BaseChannel
from mini_langgraph.errors import EmptyChannelError

V = TypeVar("V")


class NamedBarrierValue(BaseChannel[V]):
    """Barrier channel that blocks until all named sources have written.

    Once all expected sources have written (or the barrier is otherwise
    satisfied), the channel releases its accumulated value.
    """

    def __init__(
        self,
        names: list[str] | None = None,
        typ: type[V] | None = None,
    ) -> None:
        self.typ = typ
        self.names = frozenset(names) if names else frozenset()
        self.writes: dict[str, Any] = {}
        self.released = False
        self.value: V | None = None

    @property
    def empty(self) -> bool:
        if not self.names:
            return len(self.writes) == 0
        # Empty if not all required writers have checked in
        return not self.released

    def get(self) -> V:
        if not self.released:
            raise EmptyChannelError(key=self.key)
        if self.value is None:
            raise EmptyChannelError(key=self.key)
        return self.value

    def update(self, values: list[Any]) -> None:
        for value in values:
            self.writes["__all__"] = value
        if self.names and set(self.writes.keys()) >= self.names:
            self.released = True
            # Use the last write as the value
            self.value = values[-1] if values else None  # type: ignore[assignment]
        elif not self.names and values:
            # No names required, just use the last value
            self.value = values[-1]  # type: ignore[assignment]
            self.released = True

    def checkpoint(self) -> Any:
        if self.value is None:
            return None
        return {"names": list(self.names), "writes": dict(self.writes), "released": self.released, "value": self.value}

    @classmethod
    def from_checkpoint(cls, checkpoint: Any) -> NamedBarrierValue[V]:
        ch = cls(names=checkpoint["names"] if checkpoint else None)
        if checkpoint:
            ch.writes = checkpoint["writes"]
            ch.released = checkpoint["released"]
            ch.value = checkpoint["value"]
        return ch  # type: ignore[return-value]
