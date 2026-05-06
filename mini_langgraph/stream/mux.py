from __future__ import annotations
from collections import deque
from dataclasses import dataclass
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

@dataclass
class StreamMux:
    """Multiplexes multiple streams into a single iterator.

    Collects chunks from various sources and yields them in order.
    Used internally by the Pregel engine for stream output.
    """
    queue: deque = None

    def __init__(self) -> None:
        self.queue = deque()

    def write(self, event: str, data:    def write(self, event: str, data:    def write(self, event: str, data:    def write(self, event: str, data:    def write(self, event: str, data:    def write(self, event: str, data:    def write(self,   "    def write(self, event: str, data:    def write(self, event: str, data:    def write(self, event: str, data:    def write(self, event: str, data:    def write(self, eventdef write(self, event: str, data: Any) -> None:
        self.muxer.write(event, data)
