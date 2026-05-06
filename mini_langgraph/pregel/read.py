from __future__ import annotations
from typing import Any, Callable
from mini_langgraph.channels.base import BaseChannel
from mini_langgraph.types import NodeFunc, PendingWrite, Send, Command
from mini_langgraph.errors import GraphInterrupt

class PregelNode:
    def __init__(
        self,
        name: str,
        fn: NodeFunc,
        channels: dict[str, str],
    ) -> None:
        self.name = name
        self.fn = fn
        self.channels = channels  # {channel_name: mode} - mode is "read"/"write"/etc.

    def invoke(self, input: Any, config: dict | None = None) -> tuple[Any, list[PendingWrite], list[Send], Command | None]:
        """Invoke the node function with the given input.

        Returns (final_result, writes, sends, command) where:
        - writes: PendingWrite list. Dict results are written to __root__ (merged).
        - sends: Send list for triggering other nodes.
        """
        from mini_langgraph.types import Runnable
        writes: list[PendingWrite] = []
        sends: list[Send] = []
        command: Command | None = None

        if isinstance(self.fn, Runnable):
            result = self.fn.invoke(input, config)
        else:
            result = self.fn(input)

        result = self._process_result(result, writes, sends)
        # Only write dict results to __root__ as state updates.
        # Non-dict results (including Send lists) are not written to __root__.
        if isinstance(result, dict):
            writes.append(PendingWrite(channel="__root__", value=result))
        return result, writes, sends, command

    def _process_result(
        self,
        result: Any,
        writes: list[PendingWrite],
        sends: list[Send],
    ) -> Any:
        if isinstance(result, Send):
            sends.append(result)
            return None  # Send does NOT modify state
        if isinstance(result, Command):
            if result.goto:
                if isinstance(result.goto, str):
                    sends.extend(Send(result.goto, result.update or {}) for _ in [None])
                else:
                    for node in result.goto:
                        sends.append(Send(node, result.update or {}))
            if result.update:
                for key, val in result.update.items():
                    writes.append(PendingWrite(key, val))
            if result.schedule:
                sends.extend(result.schedule)
            return result.resume
        if isinstance(result, dict):
            # For StateGraph: dict results are handled by invoke() which writes to __root__.
            # Don't write individual channel writes here to avoid double-writing.
            return result
        if isinstance(result, (list, tuple)):
            for item in result:
                self._process_result(item, writes, sends)
        return result

def interrupt(value: Any = True) -> None:
    raise GraphInterrupt(interrupts=(value,))
