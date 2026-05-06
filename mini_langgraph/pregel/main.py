"""Pregel: the core execution engine (langgraph-style superstep/BSP model)."""
from __future__ import annotations
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Pregel:
    """A Pregel-style BSP (Bulk Synchronous Parallel) engine.

    Each superstep consists of:
    1. PLAN  - determine which nodes to activate
    2. EXEC  - run all active nodes (can read channels, produce writes)
    3. APPLY - BSP barrier: apply all writes atomically, advance versions
    4. GOTO  - repeat or exit

    Attributes:
        nodes:       name -> PregelNode mapping
        channels:    name -> BaseChannel mapping
        tasks_out:   source_node -> [dest_node, ...]
        tasks_in:    dest_node -> [channel_to_read, ...]
        input_channels:  channel name for external input
        output_channels: channel name for external output
    """

    nodes: dict = field(default_factory=dict)
    channels: dict = field(default_factory=dict)
    specs: dict = field(default_factory=dict)
    tasks_out: dict = field(default_factory=dict)
    tasks_in: dict = field(default_factory=dict)
    input_channels: str = "__root__"
    output_channels: str | None = None
    stream_channels: str | list | None = None
    checkpointer: Any = None
    store: Any = None
    store_ns: tuple = ()
    retry_policy: Any = None
    interrupt_after: frozenset = field(default_factory=frozenset)
    interrupt_before: frozenset = field(default_factory=frozenset)
    auto_validate: bool = True
    debug: bool = False

    # Internal mutable state
    _lock: threading.RLock = field(default_factory=threading.RLock)
    _step: int = field(default=0)
    _checkpoint: Any = field(default=None)
    _pending_writes: list = field(default_factory=list)
    _pending_sends: list = field(default_factory=list)
    _interrupted: bool = field(default=False)

    def __post_init__(self):
        if not hasattr(self, "_lock") or self._lock is None:
            self._lock = threading.RLock()
        if "__root__" not in self.channels:
            from mini_langgraph.channels.base import LastValue
            self.channels["__root__"] = LastValue()

    def invoke(self, input, config=None, *, stream=False, stream_mode="values",
               interrupt_before=None, interrupt_after=None):
        if stream:
            return self._stream(input, config, stream_mode)
        return self._run(input, config or {}, interrupt_before or frozenset(),
                         interrupt_after or frozenset())

    def _run(self, input, config, ib, ia):
        from mini_langgraph.pregel.runner import PregelRunner
        from mini_langgraph.pregel.algo import apply_writes
        from mini_langgraph.errors import GraphInterrupt, GraphRecursionError
        from mini_langgraph.channels.base import LastValue
        from mini_langgraph.types import PendingWrite

        recursion_limit = config.get("recursion_limit", 25)
        with self._lock:
            self._interrupted = False
            self._pending_writes = []
            self._pending_sends = []
            self._step = 0
            interrupted = False

            # Check for existing checkpoint (resume scenario)
            prev_step = 0
            has_saved_state = False
            # resume_value: value to inject to the interrupted node on resume
            # interrupted_node: name of the node that called interrupt()
            resume_value: Any = None
            interrupted_node: str | None = None
            if self.checkpointer:
                saved = self.checkpointer.get(config)
                if saved:
                    self._restore(saved.checkpoint, saved.metadata)
                    prev_step = saved.metadata.step if saved.metadata else 0
                    has_saved_state = True
                    # Extract interrupt info from pending_writes
                    for pw in saved.checkpoint.pending_writes or []:
                        ch = getattr(pw, "channel", None)
                        if ch == "__interrupt__":
                            resume_value = getattr(pw, "value", None)
                        elif ch == "__interrupted_node__":
                            interrupted_node = getattr(pw, "value", None)

            # Only write input to channel if this is a fresh run or input is non-None.
            # On resume (has_saved_state=True, input=None), channels are restored.
            if not has_saved_state or input is not None:
                if self.input_channels in self.channels:
                    self.channels[self.input_channels].update([input])
                else:
                    self.channels[self.input_channels] = LastValue()
                    self.channels[self.input_channels].update([input])

            prev_nodes_ran: list = []

            while True:
                if self._step >= recursion_limit:
                    raise GraphRecursionError(
                        f"Recursion limit reached ({recursion_limit})")

                # PLAN: determine tasks based on nodes that ran in the PREVIOUS step
                tasks = self._plan_next(self._step, ia, prev_nodes_ran)
                if not tasks:
                    break

                # EXEC
                runner = PregelRunner(
                    nodes=self.nodes,
                    channels=self.channels,
                    retry_policy=self.retry_policy,
                )
                all_writes: list = []
                all_sends: list = []
                nodes_ran: list = []
                step_interrupted = False

                for task in tasks:
                    task_input = self._read_task_input(task.name)
                    # On resume: inject resume_value ONLY to the node that called
                    # interrupt(). Other nodes read normally from channels.
                    if resume_value is not None and task.name == interrupted_node:
                        task_input = resume_value
                    result, writes, sends, interrupts = runner.run_task(task, task_input)
                    all_writes.extend(writes)
                    all_sends.extend(sends)
                    nodes_ran.append(task.name)
                    if interrupts:
                        saved_interrupt = list(interrupts)
                        step_interrupted = True
                        # Track which node called interrupt for resume injection
                        all_writes.append(
                            PendingWrite(channel="__interrupted_node__", value=task.name))
                        if self.checkpointer:
                            self._checkpoint_save(config, self._step)
                        break

                # Handle Send commands: inject data into __root__ for StateGraph.
                if not step_interrupted:
                    from mini_langgraph.types import Send
                    for send in all_sends:
                        if isinstance(send, Send) and send.node in self.nodes:
                            all_writes.append(
                                PendingWrite(channel="__root__", value=send.arg))

                # APPLY: BSP barrier
                if not step_interrupted:
                    apply_writes({}, {}, all_writes, self.channels, self.specs)
                    self._pending_writes.extend(all_writes)
                    self._step += 1
                    if self.checkpointer:
                        self._checkpoint_save(config, self._step)
                else:
                    # Persist interrupt values for resume detection
                    for si in (saved_interrupt if 'saved_interrupt' in dir() else []):
                        self._pending_writes.append(
                            PendingWrite(channel="__interrupt__", value=si))
                    if self.checkpointer:
                        self._checkpoint_save(config, self._step)

                # Save nodes that ran for the next iteration's PLAN phase
                prev_nodes_ran = nodes_ran

                if step_interrupted:
                    interrupted = True
                    break

            if self.checkpointer and not interrupted:
                self._checkpoint_save(config, self._step)
            if interrupted:
                raise GraphInterrupt(interrupts=tuple(saved_interrupt))
            return self._get_output()

    def _plan_next(self, step: int, interrupt_after: frozenset,
                   nodes_that_ran: list | None = None) -> list:
        """Determine which PregelTasks to run in the next superstep.

        - step == 0: start from __start__ entry point
        - step > 0: trigger downstream nodes of the nodes that ran in the previous step.
                   For nodes with conditional edges, evaluate the condition function
                   with current state to determine destinations.
        """
        from uuid import uuid4
        from mini_langgraph.types import PregelTask

        if step == 0:
            tasks = []
            for node in self.tasks_out.get("__start__", []):
                if node and node not in ("__end__", "__start__"):
                    tasks.append(PregelTask(id=str(uuid4()), name=node))
            return tasks

        # Get current state for evaluating conditional edges
        try:
            current_state = self.channels["__root__"].get()
        except Exception:
            current_state = {}

        # Trigger downstream nodes based on what ran in the PREVIOUS superstep.
        triggered: set = set()
        if nodes_that_ran:
            for node in nodes_that_ran:
                if node in self.tasks_out:
                    # Static edges
                    for dst in self.tasks_out[node]:
                        if dst and dst not in ("__end__", "__start__"):
                            triggered.add(dst)
                # Conditional edges (take precedence over static edges if defined)
                cond_key = f"_cond_edges_{node}"
                if cond_key in self.specs:
                    for cond_fn, path_map in self.specs[cond_key]:
                        # Evaluate condition with current state
                        path = cond_fn(current_state)
                        if path is None:
                            continue
                        # Normalize to list
                        if isinstance(path, str):
                            paths = [path]
                        else:
                            paths = list(path)
                        for p in paths:
                            # Apply path_map if provided
                            final_dst = path_map.get(p, p) if path_map else p
                            if final_dst and final_dst not in ("__end__", "__start__"):
                                triggered.add(final_dst)

        tasks = []
        for name in sorted(triggered):
            tasks.append(PregelTask(id=str(uuid4()), name=name))
        return tasks

    def _read_task_input(self, task_name: str) -> Any:
        """Read the input for a task from its subscribed channels.

        Falls back to __root__ if:
        - The node has no input channels defined
        - The input channel doesn't exist in the channels dict
        - The channel value is inaccessible
        """
        input_channels = self.tasks_in.get(task_name, [])

        # Find first available channel
        available_ch = None
        for ch in input_channels:
            if ch in self.channels:
                try:
                    val = self.channels[ch].get()
                    available_ch = ch
                    if len(input_channels) == 1:
                        return val
                    # For multiple channels, fall through to merge
                    break
                except Exception:
                    pass

        if not available_ch:
            # No valid input channel: fall back to __root__
            try:
                return self.channels["__root__"].get()
            except Exception:
                return {}

        if len(input_channels) == 1:
            return self.channels[available_ch].get()

        # Multiple channels: merge
        result: dict = {}
        for ch in input_channels:
            if ch in self.channels:
                try:
                    val = self.channels[ch].get()
                    if isinstance(val, dict):
                        result.update(val)
                    else:
                        result[ch] = val
                except Exception:
                    pass
        return result

    def _get_output(self) -> Any:
        if self.output_channels:
            try:
                return self.channels[self.output_channels].get()
            except Exception:
                pass
        try:
            return self.channels["__root__"].get()
        except Exception:
            return {}

    def _checkpoint_save(self, config, step: int):
        from mini_langgraph.types import Checkpoint, CheckpointMetadata
        from mini_langgraph.errors import EmptyChannelError

        channel_vals = {}
        for name, ch in self.channels.items():
            try:
                channel_vals[name] = ch.get()
            except EmptyChannelError:
                channel_vals[name] = None

        checkpoint = Checkpoint(
            id=str(uuid.uuid4()),
            channels=channel_vals,
            versions={n: 0 for n in self.channels},
            pending_writes=tuple(self._pending_writes),
        )
        metadata = CheckpointMetadata(
            source="loop",
            step=step,
            writes={getattr(pw, "channel", ""): getattr(pw, "value", None)
                    for pw in self._pending_writes[-10:]},
        )
        new_config = self.checkpointer.put(config, checkpoint, metadata)
        config.update(new_config)

    def _restore(self, checkpoint, metadata):
        from mini_langgraph.errors import EmptyChannelError
        for name, value in checkpoint.channels.items():
            if value is not None:
                if name in self.channels:
                    try:
                        self.channels[name].update([value])
                    except Exception:
                        pass
                else:
                    from mini_langgraph.channels.base import LastValue
                    self.channels[name] = LastValue()
                    try:
                        self.channels[name].update([value])
                    except Exception:
                        pass
        self._step = (metadata.step + 1) if metadata else 0
        self._pending_writes = list(checkpoint.pending_writes or [])


    def get_state(self, config, *, wait=None):
        from mini_langgraph.types import StateSnapshot
        from mini_langgraph.errors import EmptyChannelError
        if self.checkpointer:
            saved = self.checkpointer.get(config)
            if saved:
                return StateSnapshot(
                    state=saved.checkpoint.channels,
                    config=config,
                    metadata=saved.metadata,
                    pending_writes=saved.checkpoint.pending_writes,
                )
        # Fall back to in-memory channels
        channel_vals = {}
        for name, ch in self.channels.items():
            try:
                channel_vals[name] = ch.get()
            except EmptyChannelError:
                channel_vals[name] = None
        return StateSnapshot(state=channel_vals, config=config,
                             metadata=None, pending_writes=tuple())

    def update_state(self, config, values, as_next=False):
        from mini_langgraph.pregel.algo import apply_writes
        from mini_langgraph.types import PendingWrite
        writes = []
        if isinstance(values, dict):
            writes.append(PendingWrite(channel="__root__", value=values))
        else:
            writes.append(PendingWrite(channel="__root__", value=values))
        apply_writes({}, {}, writes, self.channels, self.specs)
        # Save updated state to checkpointer
        if self.checkpointer:
            self._checkpoint_save(config, self._step)
        return config

    def _stream(self, input, config, stream_mode):
        from mini_langgraph.stream.impl import PregelIterator
        return PregelIterator(
            pregel=self,
            input_value=input,
            config=config,
            stream_mode=stream_mode,
        )