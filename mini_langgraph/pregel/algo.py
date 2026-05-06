from __future__ import annotations
from typing import Any, TYPE_CHECKING

def prepare_next_tasks(
    tasks_out,
    tasks_in,
    writes,
    pending_writes,
    channels,
    step,
    interrupt_after,
    pending_sends=None,
    nodes_that_just_ran=None,
):
    """Determine which nodes to run in the next superstep."""
    from uuid import uuid4
    from mini_langgraph.types import PregelTask

    tasks = []

    if step == 0:
        start_nodes = tasks_out.get("__start__", [])
        for node in start_nodes:
            if node and node not in ("__end__", "__start__"):
                tasks.append(PregelTask(id=str(uuid4()), name=node))
        return tasks

    if nodes_that_just_ran:
        triggered = set()
        for node_name in nodes_that_just_ran:
            if node_name in tasks_out:
                for dst in tasks_out[node_name]:
                    if dst and dst not in ("__end__", "__start__"):
                        triggered.add(dst)
        for name in sorted(triggered):
            tasks.append(PregelTask(id=str(uuid4()), name=name))
        return tasks

    return tasks


def apply_writes(checkpoint, versions, writes, channels, specs):
    """Apply writes to channels and update versions (BSP barrier).

    - Writes to __root__: merges dict values into existing __root__ state.
    - Writes to named channels: updates those channels directly.
    - Auto-creates channels that don't exist.
    """
    # Collect all writes by channel
    writes_by_channel: dict = {}
    
    for pw in writes:
        if hasattr(pw, 'channel'):
            channel_name = pw.channel
            value = pw.value
        elif isinstance(pw, tuple) and len(pw) == 2:
            channel_name, value = pw
        else:
            continue
        
        writes_by_channel.setdefault(channel_name, []).append(value)

    # Apply writes per channel
    for channel_name, values in writes_by_channel.items():
        if channel_name == "__root__":
            # Merge dict writes into existing __root__ state
            try:
                current = channels["__root__"].get() if "__root__" in channels else None
            except Exception:
                current = None
            
            if not isinstance(current, dict):
                current = {"__root__": current} if current is not None else {}
            
            for val in values:
                if isinstance(val, dict):
                    current.update(val)
                elif val is not None:
                    current = val
            
            if "__root__" in channels:
                channels["__root__"].update([current])
            else:
                from mini_langgraph.channels.base import LastValue
                channels["__root__"] = LastValue()
                channels["__root__"].update([current])
        else:
            # Named channel: auto-create if needed, update with last value
            if channel_name not in channels:
                from mini_langgraph.channels.base import LastValue
                channels[channel_name] = LastValue()
            channels[channel_name].update(values)
            versions[channel_name] = versions.get(channel_name, 0) + 1


def should_interrupt(step, interrupt_after, task_names, pending_interrupt=None):
    """Determine if the current step should interrupt."""
    if pending_interrupt is not None:
        return True
    if interrupt_after:
        for name in task_names:
            if name in interrupt_after:
                return True
    return False
