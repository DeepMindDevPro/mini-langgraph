from __future__ import annotations
from dataclasses import dataclass, field
from typing import (
    Any, Callable, Mapping, TypeVar, Union,
    TYPE_CHECKING,
)

if TYPE_CHECKING:
    from mini_langgraph.checkpoint.base import BaseCheckpointSaver
    from mini_langgraph.pregel import Pregel
    from mini_langgraph.store.base import BaseStore
    from mini_langgraph.types import NodeFunc, RetryPolicy

import copy
import uuid

from mini_langgraph.channels.base import BaseChannel, LastValue
from mini_langgraph.channels.binop import BinaryOperatorAggregate
from mini_langgraph.constants import START, END, ROOT
from mini_langgraph.pregel import Pregel, PregelNode
from mini_langgraph.types import RetryPolicy

S = TypeVar("S", bound=dict)


@dataclass
class StateNodeSpec:
    """Specification for a node in the graph."""

    name: str
    fn: NodeFunc
    retry_policy: RetryPolicy | None = None
    input: type | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class StateGraph:
    """Declarative graph builder for stateful, multi-step agents.

    The StateGraph is the primary user-facing API. It lets you define a graph
    with typed state, nodes, and edges, then compile it to a Pregel engine.

    Example:
        builder = StateGraph(dict)
        builder.add_node("agent", agent_fn)
        builder.add_node("tools", tools_fn)
        builder.add_edge("agent", "tools")
        builder.add_edge("tools", "agent")
        builder.add_conditional_edges("agent", route_to_tools_or_end)
        builder.set_entry_point("agent")
        graph = builder.compile()
        result = graph.invoke({"messages": []})
    """

    def __init__(
        self,
        schema: type | None = None,
        *,
        input_schema: type | None = None,
        output_schema: type | None = None,
    ) -> None:
        self._schema = schema
        self._input_schema = input_schema
        self._output_schema = output_schema
        self._nodes: dict[str, StateNodeSpec] = {}
        self._edges: dict[str, list[str]] = {}
        self._conditional_edges: dict[str, list[tuple[Callable[[Any], str | None], str]]] = {}
        self._checkpointer: BaseCheckpointSaver | None = None
        self._store: BaseStore | None = None
        self._retry_policy: RetryPolicy | None = None
        self._interrupt_after: frozenset[str] = frozenset()
        self._interrupt_before: frozenset[str] = frozenset()
        self._recursion_limit: int = 25
        self._entry_point: str | None = None

    def add_node(
        self,
        name: str,
        fn: NodeFunc | None = None,
        *,
        retry: RetryPolicy | None = None,
        input: type | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> StateGraph:
        if name in (START, END):
            raise ValueError(f"Cannot use reserved node name '{name}'")
        if name in self._nodes:
            raise ValueError(f"Node '{name}' already exists")

        if fn is None:
            # Allow decorator syntax: @graph.add_node("name")
            def decorator(f: NodeFunc) -> NodeFunc:
                self.add_node(name, f, retry=retry, input=input, metadata=metadata)
                return f
            setattr(self, name, decorator)
            return self

        self._nodes[name] = StateNodeSpec(
            name=name,
            fn=fn,
            retry_policy=retry,
            input=input,
            metadata=metadata or {},
        )
        return self

    def add_edge(self, source: str, destination: str) -> StateGraph:
        if source not in self._nodes and source != START:
            raise ValueError(f"Source node '{source}' not found")
        if destination not in self._nodes and destination != END:
            raise ValueError(f"Destination node '{destination}' not found")
        self._edges.setdefault(source, []).append(destination)
        return self

    def add_conditional_edges(
        self,
        source: str,
        condition: Callable[[Any], str | Sequence[str] | None],
        *,
        path_map: Mapping[str, str] | None = None,
    ) -> StateGraph:
        if source not in self._nodes and source != START:
            raise ValueError(f"Source node '{source}' not found")
        self._conditional_edges.setdefault(source, []).append((condition, path_map or {}))
        return self

    def set_entry_point(self, node: str) -> StateGraph:
        if node not in self._nodes:
            raise ValueError(f"Entry point node '{node}' not found")
        self._entry_point = node
        self._edges.setdefault(START, []).append(node)
        return self

    def set_finish_point(self, node: str) -> StateGraph:
        if node not in self._nodes:
            raise ValueError(f"Finish point node '{node}' not found")
        self.add_edge(node, END)
        return self

    def set_checkpointer(self, checkpointer: BaseCheckpointSaver) -> StateGraph:
        self._checkpointer = checkpointer
        return self

    def set_store(self, store: BaseStore) -> StateGraph:
        self._store = store
        return self

    def set_retry_policy(self, retry_policy: RetryPolicy) -> StateGraph:
        self._retry_policy = retry_policy
        return self

    def compile(
        self,
        checkpointer: BaseCheckpointSaver | None = None,
        *,
        store: BaseStore | None = None,
        interrupt_after: Sequence[str] | None = None,
        interrupt_before: Sequence[str] | None = None,
        recursion_limit: int = 25,
    ) -> Pregel:
        if not self._nodes:
            raise ValueError("Graph has no nodes. Add at least one node before compiling.")
        if START not in self._edges and self._entry_point:
            self._edges.setdefault(START, []).append(self._entry_point)

        # Build PregelNodes
        nodes: dict[str, PregelNode] = {}
        channels: dict[str, BaseChannel] = {}
        specs: dict[str, Any] = {}

        # Create channels from schema (shared state channels)
        schema = self._schema or dict
        if hasattr(schema, "__annotations__"):
            for key, typ in schema.__annotations__.items():
                channels[key] = LastValue(typ)
            channels["__root__"] = LastValue()
        elif schema and schema != dict:
            channels["__root__"] = LastValue(schema)
        else:
            channels["__root__"] = LastValue()

        # Only create schema channels + __root__. No per-node channels in StateGraph.
        pass  # Channels are already created from schema above

        # Build tasks_out: source_node -> [dest_node, ...]
        # Note: nodes with conditional_edges do NOT use static edges for routing.
        # Static edges are only for nodes WITHOUT conditional edges.
        tasks_out: dict[str, list[str]] = {}
        for src, dsts in self._edges.items():
            if src not in self._conditional_edges:
                tasks_out.setdefault(src, []).extend(dsts)

        # Pass conditional edges routing info via specs
        # Format: node_name -> [(condition_fn, path_map), ...]
        for src, cond_list in self._conditional_edges.items():
            specs[f"_cond_edges_{src}"] = cond_list

        # In StateGraph, ALL nodes read from __root__ (shared state).
        # The graph edges control execution order (tasks_out), not data flow.
        # Every node reads the full accumulated state and writes updates to it.
        tasks_in: dict[str, list[str]] = {}
        for name in self._nodes:
            tasks_in[name] = ["__root__"]

        # Create PregelNodes
        for name, spec in self._nodes.items():
            read_channels = tasks_in.get(name, [])
            nodes[name] = PregelNode(
                name=name,
                fn=spec.fn,
                channels={ch: "read" for ch in read_channels},
            )

        # Special handling: __start__ itself reads from __root__
        # (This ensures entry point nodes can access the input)
        nodes["__start__"] = PregelNode(
            name="__start__",
            fn=lambda x: None,
            channels={},
        )

        # Determine input/output channels
        input_ch = self._input_schema or "__root__"
        output_ch = self._output_schema or "__root__"

        return Pregel(
            nodes=nodes,
            channels=channels,
            specs=specs,
            tasks_out=tasks_out,
            tasks_in=tasks_in,
            input_channels=input_ch,
            output_channels=output_ch,
            stream_channels=list(channels.keys()),
            checkpointer=checkpointer or self._checkpointer,
            store=store or self._store,
            retry_policy=self._retry_policy,
            interrupt_after=frozenset(interrupt_after or self._interrupt_after),
            interrupt_before=frozenset(interrupt_before or self._interrupt_before),
            auto_validate=True,
            debug=False,
        )


def add_messages(left: list, right: Any) -> list:
    """Reducer: append new messages to the message list."""
    if not isinstance(left, list):
        left = []
    if isinstance(right, (list, tuple)):
        return left + list(right)
    return left + [right]
