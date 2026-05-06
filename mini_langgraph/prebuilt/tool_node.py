from __future__ import annotations
from typing import Any, Callable, Literal, Sequence, TYPE_CHECKING

if TYPE_CHECKING:
    pass

from dataclasses import dataclass

from mini_langgraph.graph.state import StateGraph
from mini_langgraph.types import Command, Send
from mini_langgraph.constants import END


@dataclass
class ToolNode:
    """A node that executes tools.

    Takes a list of tools and executes the ones specified in tool_calls.
    The tool_calls are expected to be in the state under the key "tool_calls".
    Results are written to the "messages" channel.
    """
    tools: dict[str, Callable[..., Any]]

    def __init__(
        self,
        tools: Sequence[Callable[..., Any]] | dict[str, Callable[..., Any]],
    ) -> None:
        if isinstance(tools, dict):
            self.tools = tools
        else:
            self.tools = {t.__name__: t for t in tools}

    def invoke(self, input: dict[str, Any]) -> dict[str, Any]:
        tool_calls = input.get("tool_calls", [])
        if not tool_calls:
            return {"messages": []}

        results = []
        for call in tool_calls:
            name = call.get("name") or call.get("function", {}).get("name", "")
            args = call.get("args") or call.get("function", {}).get("arguments", {})

            if isinstance(args, str):
                import json
                try:
                    args = json.loads(args)
                except Exception:
                    args = {}

            tool = self.tools.get(name)
            if tool:
                try:
                    result = tool(**args)
                except Exception as e:
                    result = f"Error: {e}"
            else:
                result = f"Tool '{name}' not found"

            results.append({
                "role": "tool",
                "name": name,
                "content": str(result),
                "tool_call_id": call.get("id", ""),
            })

        return {"messages": results}


def tools_condition(
    state: dict[str, Any],
) -> Literal["__end__", "tools"]:
    """Standard condition: if tool_calls exist, go to tools; else end."""
    tool_calls = state.get("tool_calls", [])
    if tool_calls:
        return "tools"
    return END


def create_react_agent(
    model: Any,
    tools: Sequence[Callable[..., Any]] | dict[str, Callable[..., Any]],
    *,
    state_schema: type | None = None,
    checkpointer: Any = None,
    store: Any = None,
) -> Any:
    """Create a ReAct agent graph.

    This creates a StateGraph with:
    - "agent" node: calls the model with tools and current state
    - "tools" node: executes tools from tool_calls

    Args:
        model: A callable that takes state and returns an LLM response dict
        tools: A list or dict of tools
        state_schema: Optional TypedDict schema for state
        checkpointer: Optional checkpointer for durability
        store: Optional store for long-term memory

    Returns:
        A compiled Pregel graph
    """
    from mini_langgraph.channels.binop import BinaryOperatorAggregate
    from mini_langgraph.graph.state import StateGraph, add_messages

    schema = state_schema or dict

    graph = StateGraph(schema)

    # Tool node
    tool_node = ToolNode(tools)
    graph.add_node("tools", tool_node.invoke)

    # Agent node
    def agent_node(state: dict[str, Any]) -> dict[str, Any]:
        response = model(state)
        return response

    graph.add_node("agent", agent_node)

    # Edges
    graph.add_edge("agent", "tools")
    graph.add_edge("agent", END)
    graph.add_conditional_edges("agent", tools_condition)
    graph.add_edge("tools", "agent")

    graph.set_entry_point("agent")

    return graph.compile(
        checkpointer=checkpointer,
        store=store,
    )
