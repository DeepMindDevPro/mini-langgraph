"""Error types for mini-langgraph."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from mini_langgraph.types import Command


class MiniLangGraphError(Exception):
    """Base class for all framework errors."""


class EmptyChannelError(MiniLangGraphError):
    """Raised when reading from a channel that has never been written."""

    def __init__(self, key: str = ""):
        super().__init__(f"No value written to channel '{key}'")
        self.key = key


class InvalidUpdateError(MiniLangGraphError):
    """Raised when a channel receives an invalid update sequence."""

    def __init__(self, key: str = "", message: str = ""):
        super().__init__(f"Invalid update for channel '{key}': {message}")
        self.key = key


class GraphRecursionError(MiniLangGraphError):
    """Raised when the recursion limit is reached."""

    def __init__(self, message: str = "Recursion limit reached"):
        super().__init__(message)
        self.limit = int(message.split()[-1]) if message.split()[-1].isdigit() else -1


class GraphBubbleUp(MiniLangGraphError):
    """Internal: signals control-flow events that should bubble up the loop."""

    pass


class GraphInterrupt(GraphBubbleUp):
    """Raised by `interrupt()` inside a node, captured by the loop.

    Carries one or more interrupt payloads. The loop persists them in the
    pending writes of the current checkpoint so the caller can resume with
    `Command(resume=...)`.
    """

    def __init__(self, interrupts: tuple[Any, ...] = ()):
        super().__init__(f"Interrupt: {interrupts!r}")
        self.interrupts = interrupts

    def __repr__(self) -> str:
        return f"GraphInterrupt({self.interrupts!r})"


class NodeInterrupt(GraphInterrupt):
    """Convenience alias for user-thrown node interrupts."""

    pass


class ParentCommand(GraphBubbleUp):
    """Raised when a subgraph node returns a Command targeting a parent graph."""

    def __init__(self, command: "Command"):
        super().__init__(f"ParentCommand: {command!r}")
        self.command = command


class TaskTimeoutError(MiniLangGraphError):
    """Raised when a node exceeds its configured timeout."""

    def __init__(self, node: str, timeout: float):
        super().__init__(f"Node '{node}' exceeded timeout of {timeout}s")
        self.node = node
        self.timeout = timeout
