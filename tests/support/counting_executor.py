"""A CPU executor that records how many thunks run at once, for concurrency-cap tests."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any


class CountingExecutor:
    """Runs each thunk inline after a short pause, so callers overlap, and records the peak.

    Bind it with ``bind_cpu_executor`` and read :attr:`peak` once the calls are done.
    """

    def __init__(self) -> None:
        self.running = 0
        self.peak = 0

    async def run(self, fn: Callable[[], Any], *, label: str | None = None) -> Any:
        self.running += 1
        self.peak = max(self.peak, self.running)

        try:
            await asyncio.sleep(0.001)

            return fn()

        finally:
            self.running -= 1
