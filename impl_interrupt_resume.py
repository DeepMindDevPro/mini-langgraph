"""Fix Interrupt + Resume semantics in main.py."""
import os

ROOT = "/Users/gechunfa1/Documents/ai-code/mini-langgraph"
main_py = os.path.join(ROOT, "mini_langgraph/pregel/main.py")

with open(main_py) as f:
    content = f.read()

# 1. Replace the _run method's resume/interrupt handling
# Find and replace the entire _run method
old_run = '''    def _run(self, input, config, ib, ia):
        from mini_langgraph.pregel.runner import PregelRunner
        from mini_langgraph.pregel.algo import apply_writes
        from mini_langgraph.errors import GraphInterrupt, GraphRecursionError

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
            was_interrupted, resume_value = False, None
            if self.checkpointer:
                saved = self.checkpointer.get(config)
                if saved:
                    self._restore(saved.checkpoint, saved.metadata)
                    prev_step = saved.metadata.step if saved.metadata else 0
                    has_saved_state = True
                    # Check if any pending write is an interrupt
                    for pw in saved.checkpoint.pending_writes or []:
                        ch = getattr(pw, "channel", None)
                        if ch == "__interrupt__":
                            was_interrupted = True
                            resume_value = getattr(pw, "value", None)
                            break

            # Only write input to channel if this is a fresh run or input is non-None.
            # On resume (has_saved_state=True, input=None), channels are restored.
            if not has_saved_state or input is not None:
                if self.input_channels in self.channels:
                    self.channels[self.input_channels].update([input])
                else:
                    from mini_langgraph.channels.base import LastValue
                    self.channels[self.input_channels] = LastValue()
                    self.channels[self.input_channels].update([input])

            # On resume (after interrupt was persisted), trigger downstream nodes.
            # The interrupted node(s) will be re-run if they were in prev_nodes_ran.
            # Simple approach: just re-run __start__ tasks and let the engine sort it out.
            prev_nodes_ran: list = []
            if was_interrupted:
                # Find which nodes were interrupted by looking at what wrote __interrupt__
                # Since we don't track this, we re-trigger from __start__ but skip
                # nodes that were interrupted (by checking if their channel is empty).
                # Simple approach: just re-run __start__ as normal
                pass  # Will re-run from __start__ as normal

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
                    # On resume: inject the resume value so the node can observe
                    # the interrupt payload and decide how to proceed
                    if resume_value is not None:
                        task_input = resume_value
                    result, writes, sends, interrupts = runner.run_task(task, task_input)
                    all_writes.extend(writes)
                    all_sends.extend(sends)
                    nodes_ran.append(task.name)
                    if interrupts:
                        saved_interrupt = list(interrupts)
                        step_interrupted = True
                        if self.checkpointer:
                            self._checkpoint_save(config, self._step)
                        break

                # Handle Send commands: inject data into __root__ for StateGraph.
                # Send data becomes a state update (merged into __root__).
                if not step_interrupted:
                    from mini_langgraph.types import Send
                    for send in all_sends:
                        if isinstance(send, Send) and send.node in self.nodes:
                            from mini_langgraph.types import PendingWrite
                            # Write to __root__ as a state update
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
                    # Persist interrupt values in _pending_writes for resume detection
                    from mini_langgraph.types import PendingWrite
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
            return self._get_output()'''

new_run = '''    def _run(self, input, config, ib, ia):
        from mini_langgraph.pregel.runner import PregelRunner
        from mini_langgraph.pregel.algo import apply_writes
        from mini_langgraph.errors import GraphInterrupt, GraphRecursionError
        from mini_langgraph.channels.base import LastValue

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
                        from mini_langgraph.types import PendingWrite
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
                    from mini_langgraph.types import PendingWrite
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
            return self._get_output()'''

if old_run in content:
    content = content.replace(old_run, new_run)
    with open(main_py, "w") as f:
        f.write(content)
    print("main.py _run updated successfully")
else:
    print("ERROR: _run pattern not found in main.py")
    # Print what's there instead
    idx = content.find("def _run(self, input")
    if idx >= 0:
        print(repr(content[idx:idx+200]))
    idx2 = content.find("was_interrupted, resume_value")
    if idx2 >= 0:
        print(repr(content[idx2-50:idx2+100]))

print("Done!")