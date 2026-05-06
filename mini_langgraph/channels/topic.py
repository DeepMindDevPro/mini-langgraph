"""Topic channel for mini-langgraph."""
from __future__ import annotations

from typing import Any, TypeVar

from mini_langgraph.channels.base import BaseChannel
from mini_langgraph.errors import EmptyChannelError

T = TypeVar("T")


class Topic(BaseChannel[list[T]]):
    """A PubSub-style topic channel.

    Collects values written during a superstep and makes them available
    as a list. Used for fan-out / fan-in patterns where multiple nodes
    write to the same channel.
    """

    def __init__(
        self,
        typ: type[T] | None = None,
        accumulate: bool = False,
        deduplicate: bool = False,
    ) -> None:
        self.typ = typ
        self.accumulate = accumulate
        self.deduplicate = deduplicate
        self.seen: set[int] = set()
        self.values: list[T] = []

    @property
    def empty(self) -> bool:
        return len(self.values) == 0

    def get(self) -> list[T]:
        if not self.values:
            raise EmptyChannelError(key=self.key)
        return list(self.values)

    def update(self, values: list[Any]) -> None:
        for value in values:
            if self.deduplicate:
                try:
                    h = hash(value)
                    if h in self.seen:
                        continue
                    self.seen.add(h)
                except TypeError:
                    pass  # Unhashable, accept anyway
            self.values.append(value)  # type: ignore[append]

    def checkpoint(self) -> tuple[list[T], set[int]] | None:
        if not self.values:
            return None
        return (list(self.values), set(self.seen))

    @classmethod
    def from_checkpoint(cls, checkpoint: Any) -> Topic[T]:
        ch = cls()
        if checkpoint is not None:
            ch.values, ch.seen = checkpoint
        return ch  # type: ignore[return-value]
