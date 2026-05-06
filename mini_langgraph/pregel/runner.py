from __future__ import annotations
import time
import random
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from mini_langgraph.types import PregelTask, PendingWrite, Send, RetryPolicy


class PregelRunner:
    """Executes Pregel tasks within a superstep (BSP iteration).

    Handles retry policies and exception wrapping. Actual node execution
    (reading channels, invoking the function, producing writes) is done
    by PregelNode.invoke() in read.py.
    """

    def __init__(
        self,
        nodes: dict[str, Any],
        channels: dict[str, Any],
        retry_policy: RetryPolicy | None = None,
        timeout: float | None = None,
    ) -> None:
        self.nodes = nodes
        self.channels = channels
        self.retry_policy = retry_policy
        self.timeout = timeout

    def run_task(
        self,
        task: "PregelTask",
        input: Any = None,
    ) -> tuple[Any, list["PendingWrite"], list["Send"], tuple]:
        """Run a single task, calling node.invoke() with retry handling.

        Returns (result, writes, sends, interrupts).
        """
        from mini_langgraph.errors import GraphInterrupt

        node = self.nodes.get(task.name)
        if node is None:
            return None, [], [], ()

        interrupts: tuple = ()
        last_error: BaseException | None = None

        for attempt in range(self._num_attempts()):
            try:
                result, writes, sends, interrupts = node.invoke(input)
                return result, writes, sends, interrupts
            except GraphInterrupt as e:
                interrupts = e.interrupts or ()
                return None, [], [], interrupts
            except Exception as e:  # noqa: BLE001
                last_error = e
                if self._should_retry(attempt):
                    time.sleep(self._compute_delay(attempt))
                    continue
                raise

        raise last_error if last_error else RuntimeError("unreachable")

    def _num_attempts(self) -> int:
        if self.retry_policy:
            return self.retry_policy.number
        return 1

    def _should_retry(self, attempt: int) -> bool:
        if self.retry_policy and attempt < self._num_attempts() - 1:
            return True
        return False

    def _compute_delay(self, attempt: int) -> float:
        if not self.retry_policy:
            return 0.0
        delay = self.retry_policy.min_seconds * (
            2 ** attempt if not self.retry_policy.backoff else
            self.retry_policy.backoff(attempt, self.retry_policy.min_seconds)
        )
        delay = min(delay, self.retry_policy.max_seconds)
        if self.retry_policy.jitter:
            delay *= 0.5 + random.random()
        return delay
