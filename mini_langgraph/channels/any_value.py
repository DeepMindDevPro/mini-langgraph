"""AnyValue channel for mini-langgraph."""
from __future__ import annotations

from typing import Any, TypeVar

from mini_langgraph.channels.base import BaseChannel
from mini_langgraph.errors import EmptyChannelError

V = TypeVar("V")


class AnyValue(BaseChannel[V]):
    """Channel that returns the first value written, ignoring subsequent writes.

    Useful for conditional control flow where you only care about the first
    signal and want to ignore redundant writes.
    """

    def __init__(self, typ: type[V] | None = None) -> None:
        self.typ = typ
        self.value: V | None = None
        self.set = False

    @property
    def empty(self) -> bool:
        return not self.set

    def get(self) -> V:
        if not self.set:
            raise EmptyChannelError(key=self.key)
        return self.value  # type: ignore[return-value]

    def update(self, values: list[Any]) -> None:
        if not self.set and values:
            self.value = values[0]
            self.set = True

    def checkpoint(self) -> tuple[Any, bool] | None:
        if self.value is None:
            return None
        return (self.value, self.set)

    @classmethod
    def from_checkpoint(cls, checkpoint: Any) -> AnyValue[V]:
        ch = cls()
        if checkpoint is not None:
            ch.value, ch.set = checkpoint
        return ch  # type: ignore[return-value]
