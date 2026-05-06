"""Base channel interface for mini-langgraph."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Generic, TypeVar

from mini_langgraph.errors import EmptyChannelError

V = TypeVar("V")


class BaseChannel(ABC, Generic[V]):
    """Abstract base class for all channel types.

    A channel holds a typed value that can be read and updated by nodes.
    Channels are committed at the end of each superstep (BSP model).
    """

    key: str = ""

    @property
    @abstractmethod
    def empty(self) -> bool:
        """Return True if this channel has no value (never written)."""

    @abstractmethod
    def get(self) -> V:
        """Read the current value. Raises EmptyChannelError if empty."""

    @abstractmethod
    def update(self, values: list[Any]) -> None:
        """Apply a sequence of updates (batch of writes) to the channel."""

    def checkpoint(self) -> Any:
        """Return a serializable snapshot for the current state."""
        try:
            return self.get()
        except EmptyChannelError:
            return None

    @classmethod
    @abstractmethod
    def from_checkpoint(cls, checkpoint: Any) -> BaseChannel[V]:
        """Restore a channel from a checkpoint snapshot."""


class LastValue(BaseChannel[V]):
    """Channel that always returns the most recent value written.

    This is the default channel type for state keys.
    """

    def __init__(self, typ: type[V] | None = None) -> None:
        self.typ = typ
        self.value: V | None = None

    @property
    def empty(self) -> bool:
        return self.value is None

    def get(self) -> V:
        if self.value is None:
            raise EmptyChannelError(key=self.key)
        return self.value

    def update(self, values: list[Any]) -> None:
        if values:
            self.value = values[-1]

    def checkpoint(self) -> Any:
        return self.value

    @classmethod
    def from_checkpoint(cls, checkpoint: Any) -> LastValue[V]:
        ch = cls()
        ch.value = checkpoint
        return ch
