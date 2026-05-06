"""BinaryOperatorAggregate channel for mini-langgraph."""
from __future__ import annotations

from typing import Any, Callable, TypeVar

from mini_langgraph.channels.base import BaseChannel
from mini_langgraph.errors import EmptyChannelError, InvalidUpdateError

V = TypeVar("V")


class BinaryOperatorAggregate(BaseChannel[V]):
    """Channel that aggregates values using a binary operator.

    The reducer function takes (current_value, new_value) and returns the new
    accumulated value. Initial value is determined by ``__initial__`` class
    attribute or the ``initial`` constructor argument.

    Examples:
        - Sum integers: BinaryOperatorAggregate(int, lambda a, b: a + b, initial=0)
        - AND booleans: BinaryOperatorAggregate(bool, lambda a, b: a and b, initial=True)
        - Concat lists: BinaryOperatorAggregate(list, lambda a, b: a + b, initial=[])
    """

    def __init__(
        self,
        typ: type[V],
        reducer: Callable[[V, Any], V],
        initial: V | None = None,
    ) -> None:
        self.typ = typ
        self.reducer = reducer
        self.initial = initial
        self.value: V | None = None

    @property
    def empty(self) -> bool:
        return self.value is None

    def get(self) -> V:
        if self.value is None:
            if self.initial is not None:
                return self.initial
            raise EmptyChannelError(key=self.key)
        return self.value

    def update(self, values: list[Any]) -> None:
        for value in values:
            if self.value is None:
                if self.initial is not None:
                    self.value = self.reducer(self.initial, value)
                else:
                    self.value = value  # type: ignore[assignment]
            else:
                try:
                    self.value = self.reducer(self.value, value)
                except Exception as e:
                    raise InvalidUpdateError(key=self.key, message=str(e)) from e

    def checkpoint(self) -> tuple[Any, Any] | None:
        if self.value is None:
            return None
        return (self.initial, self.value)

    @classmethod
    def from_checkpoint(cls, checkpoint: Any) -> BinaryOperatorAggregate[V]:
        ch = cls(typ=object, reducer=lambda a, b: b)
        if checkpoint is not None:
            ch.initial, ch.value = checkpoint
        return ch  # type: ignore[return-value]
