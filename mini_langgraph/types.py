"""Core type definitions for mini-langgraph."""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Generic,
    Literal,
    Mapping,
    NamedTuple,
    Protocol,
    Sequence,
    TypeVar,
    Union,
    runtime_checkable,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from mini_langgraph.channels.base import BaseChannel
    from mini_langgraph.checkpoint.base import BaseCheckpointSaver
    from mini_langgraph.store.base import BaseStore

V = TypeVar("V")
T = TypeVar("T")

# ---------------------------------------------------------------------------
# Channel Writes
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PendingWrite:
    """A pending write to a channel."""

    channel: str
    """Channel name."""
    value: Any
    """Value to write."""
    tag: str = ""
    """Optional tag (used for conditional writes, etc.)."""

    def __repr__(self) -> str:
        return f"PendingWrite({self.channel!r}, {self.value!r}, tag={self.tag!r})"


# ---------------------------------------------------------------------------
# Send / Command
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Send:
    """Dynamically fan out to another node from within a step.

    The node is invoked in the next superstep, receiving the state's
    current values. It can write to channels as normal.
    """

    node: str
    arg: Any

    def __repr__(self) -> str:
        return f"Send({self.node!r}, {self.arg!r})"


@dataclass(frozen=True)
class Command:
    """Control the next node to execute and/or update state from within a node.

    - ``goto``: skip to a specific node instead of continuing.
    - ``update``: apply updates to state channels after the node finishes.
    - ``resume``: provide values to be returned from ``interrupt()`` calls.
    """

    goto: str | Sequence[str] | None = None
    """Node(s) to execute next. None means continue to next in edges."""
    update: Mapping[str, Any] | None = None
    """Updates to apply to channels after the node finishes."""
    resume: Any = None
    """Value(s) to return from pending ``interrupt()`` calls."""
    schedule: Sequence[Send] | None = None
    """Additional sends to schedule (fan-out)."""
    ns: Sequence[str] | None = None
    """Namespace for subgraphs."""


# ---------------------------------------------------------------------------
# Interrupt
# ---------------------------------------------------------------------------


@dataclass
class Interrupt:
    """An interrupt signal produced by the graph.

    Used by ``interrupt()`` inside a node to pause execution and return
    control to the caller with a payload. The caller resumes with
    ``Command(resume=...)``.
    """

    value: Any
    """The interrupt payload."""

    def __repr__(self) -> str:
        return f"Interrupt({self.value!r})"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Interrupt):
            return self.value == other.value
        return False


# ---------------------------------------------------------------------------
# RetryPolicy
# ---------------------------------------------------------------------------


@dataclass
class RetryPolicy:
    """Node-level retry policy."""

    types: Sequence[type[Exception]] = (Exception,)
    """Exception types to retry."""
    number: int = 3
    """Maximum number of retry attempts."""
    min_seconds: float = 1
    """Minimum delay between retries (seconds)."""
    max_seconds: float = 10
    """Maximum delay between retries (seconds)."""
    jitter: bool = True
    """Whether to add random jitter to delays."""
    backoff: Callable[[int, float], float] | None = None
    """Custom backoff function (attempts, delay) -> new_delay."""

    def __post_init__(self) -> None:
        if isinstance(self.types, tuple) and len(self.types) == 1:
            # Handle single exception type passed as tuple
            pass


# ---------------------------------------------------------------------------
# Checkpoint
# ---------------------------------------------------------------------------


@dataclass
class Checkpoint:
    """A snapshot of the graph's channels at a specific step."""

    id: str
    """Unique checkpoint ID (usually a ULID or timestamp)."""
    channels: Mapping[str, Any]
    """Map of channel name -> current value."""
    versions: Mapping[str, int]
    """Map of channel name -> version number."""
    pending_writes: Sequence[PendingWrite] = field(default_factory=tuple)
    """Writes that were applied before interrupt but not yet committed."""

    def __post_init__(self) -> None:
        if not self.id:
            self.id = str(uuid.uuid4())


@dataclass
class CheckpointMetadata:
    """Metadata attached to a checkpoint."""

    source: Literal["input", "loop", "update", "fork"] = "input"
    """Source of this checkpoint."""
    step: int = -1
    """Step number."""
    writes: Mapping[str, Any] = field(default_factory=dict)
    """Most recent writes from this step."""
    parent_config_id: str | None = None
    """ID of the parent checkpoint (for time travel)."""
    interrutps: Sequence[Any] = field(default_factory=tuple)
    """Active interrupts at this checkpoint."""
    ns: Sequence[str] = field(default_factory=tuple)
    """Namespace (for subgraphs)."""


@dataclass
class CheckpointTuple:
    """A checkpoint plus its metadata."""

    config: dict
    """Config used to create this checkpoint (contains thread_id, etc.)."""
    checkpoint: Checkpoint
    """The checkpoint data."""
    metadata: CheckpointMetadata
    """Metadata associated with the checkpoint."""
    parent_config: dict | None = None
    """Parent config for time travel."""


@dataclass
class StateSnapshot:
    """The full state of the graph at a given point."""

    state: Mapping[str, Any]
    """Current values of all channels."""
    config: dict
    """Config used to get this snapshot."""
    metadata: CheckpointMetadata | None = None
    """Metadata of the checkpoint this snapshot is based on."""
    next_nodes: Sequence[str] = field(default_factory=tuple)
    """Nodes that would run next (if not interrupted)."""
    pending_writes: Sequence[PendingWrite] = field(default_factory=tuple)
    """Writes waiting to be applied."""
    tasks: Sequence[PregelTask] = field(default_factory=tuple)


@dataclass
class PregelTask:
    """A task that was or will be executed in a superstep."""

    id: str
    """Unique task ID."""
    name: str
    """Node name."""
    input: Any = None
    """Input to the task."""
    result: Any = None
    """Result from the task (after execution)."""
    error: BaseException | None = None
    """Error if task failed."""
    interrupts: tuple[Any, ...] = field(default_factory=tuple)


# ---------------------------------------------------------------------------
# Stream
# ---------------------------------------------------------------------------

StreamMode = Literal["values", "updates", "debug", "messages"]


@dataclass
class StreamChunk:
    """A single chunk of streamed output."""

    event: str
    """Event name."""
    data: Any
    """Event data."""
    metadata: dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Runnable / Node types
# ---------------------------------------------------------------------------

if TYPE_CHECKING:
    from collections.abc import Iterator

    from mini_langgraph.graph.state import StateGraph


@runtime_checkable
class Runnable(Protocol):
    """Minimal Runnable interface for nodes."""

    def invoke(self, input: Any, config: dict | None = None) -> Any:
        ...

    def batch(
        self, inputs: list[Any], configs: list[dict | None] | None = None
    ) -> list[Any]:
        ...


# Type alias for node functions
NodeFunc = Union[Callable[[Any], Any], Runnable]
"""A node is either a plain function or a Runnable object."""


# ---------------------------------------------------------------------------
# Pregel Config
# ---------------------------------------------------------------------------


@dataclass
class PregelConfig(NamedTuple):
    """Configuration for a Pregel instance."""

    nodes: dict[str, NodeMapping]
    channels: dict[str, BaseChannel]
    tasks_out: dict[str, list[str]]
    tasks_in: dict[str, list[str]]
    input_channels: str
    output_channels: str | None
    stream_channels: str | list[str] | None
    checkpointer: BaseCheckpointSaver | None
    store: BaseStore | None
    store_ns: Sequence[str]
    retry_policy: RetryPolicy | None
    interrupt_after: frozenset[str]
    interrupt_before: frozenset[str]
    auto_validate: bool
    debug: bool


@dataclass
class NodeMapping:
    """Maps a node name to its callable/channel spec."""

    name: str
    fn: NodeFunc
    channels: dict[str, str]
    triggers: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
