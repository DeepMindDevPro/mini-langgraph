"""EphemeralValue channel for mini-langgraph."""
from __future__ import annotations

from typing import Any, TypeVar

from mini_langgraph.channels.base import BaseChannel
from mini_langgraph.errors import EmptyChannelError

V = TypeVar("V")


class EphemeralValue(BaseChannel[V]):
    """Channel whose value is only visible within a single superstep.

    The value is consumed on the first read, making it suitable for input
    parameters that should not persist across steps.
    """

    def __init__(self, typ: type[V] | None = None) -> None:
        self.typ = typ
        self.value: V | None = None
        self.consumed = False

    @property
    def empty(self) -> bool:
        return self.value is None or self.consumed

    def get(self) -> V:
        if self.value is None or self.consumed:
            raise EmptyChannelError(key=self.key)
        self.consumed = True
        return self.value

    def update(self, values: list[Any]) -> None:
        if values:
            self.value = values[-1]
            self.consumed = False

    def checkpoint(self) -> Any:
        # Ephemeral values are not persisted
        return None

    @classmethod
    def from_checkpoint(cls, checkpoint: Any) -> EphemeralValue[V]:
        ch = cls()
        ch.value = None
        ch.consumed = False
        return ch
