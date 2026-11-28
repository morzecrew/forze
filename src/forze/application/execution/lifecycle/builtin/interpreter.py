"""Settle the interpreter once startup has finished.

Startup builds a heap that lives as long as the process: modules, schemas, specs, the
dependency graph, the operation registry. Every full garbage collection walks all of it
with the event loop stopped, so a process with a large startup heap pauses for that long,
every time. :func:`gc.freeze` moves what exists into a permanent generation the collector
skips, so a full collection walks only what was made since.

The switch interval is how long a thread holding the interpreter keeps it from another
that asks for it (CPython's default is 5 ms). Work offloaded to a thread that holds the
interpreter, such as pure-Python CPU work, makes the loop wait up to that long each time
it asks for the interpreter back.
"""

import asyncio
import gc
import sys
import threading
from contextlib import suppress
from datetime import timedelta
from typing import TYPE_CHECKING, Final, final

import attrs

from forze.application._logger import logger
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.base.exceptions import exc
from forze.base.primitives import StrKey

if TYPE_CHECKING:
    from forze.application.execution.context import ExecutionContext

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class _ProcessSettle:
    """The process-global state every open settle shares, undone when the last scope that
    holds it closes, in whatever order the scopes close."""

    lock: threading.Lock = attrs.field(factory=threading.Lock)

    freezers: int = 0
    """Open scopes that froze the heap."""

    unfreeze_at_end: bool = False
    """The first of them found the heap unfrozen. A freeze the application made itself is
    left in place."""

    interval_holders: int = 0
    """Open scopes that set the switch interval."""

    original_interval: float = 0.0
    """The switch interval before the first of them set it."""

    # ....................... #

    def hold(self, *, freeze: bool, interval: float | None) -> None:
        with self.lock:
            if freeze:
                if self.freezers == 0:
                    self.unfreeze_at_end = gc.get_freeze_count() == 0

                self.freezers += 1
                # Collected first, so the frozen heap holds no garbage. Each scope freezes
                # what its own startup built.
                gc.collect()
                gc.freeze()

            if interval is not None:
                if self.interval_holders == 0:
                    self.original_interval = sys.getswitchinterval()

                self.interval_holders += 1
                sys.setswitchinterval(interval)

    # ....................... #

    def release(self, *, freeze: bool, interval: float | None) -> None:
        with self.lock:
            if freeze:
                self.freezers -= 1

                if self.freezers == 0 and self.unfreeze_at_end:
                    gc.unfreeze()

            if interval is not None:
                self.interval_holders -= 1

                if self.interval_holders == 0:
                    sys.setswitchinterval(self.original_interval)


_PROCESS: Final[_ProcessSettle] = _ProcessSettle()


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _SettleStartup(LifecycleHook):
    """Settle the interpreter as soon as every step's startup has returned."""

    freeze_heap: bool
    switch_interval: float | None

    scopes: dict[int, asyncio.Task[None]] = attrs.field(factory=dict, init=False)
    """Each open scope's settle, by its context's identity: a frozen plan hands the same
    hooks to every runtime built on it."""

    # ....................... #

    async def __call__(self, ctx: "ExecutionContext") -> None:
        task = self.scopes.get(id(ctx))

        if task is not None and not task.done():
            return

        self.scopes[id(ctx)] = asyncio.create_task(self._settle(ctx), name="interpreter_settle")

    # ....................... #

    async def _settle(self, ctx: "ExecutionContext") -> None:
        # After every step's startup, not in a wave of its own: what later waves build is
        # part of the heap worth freezing.
        await ctx.lifecycle.wait_started()

        _PROCESS.hold(freeze=self.freeze_heap, interval=self.switch_interval)

        logger.info(
            "Interpreter settled: %s object(s) frozen, switch interval %.4fs",
            gc.get_freeze_count(),
            sys.getswitchinterval(),
        )

    # ....................... #

    async def restore(self, ctx: "ExecutionContext") -> None:
        """Stop this scope's settle if it is still waiting, or release the one that ran."""

        task = self.scopes.pop(id(ctx), None)

        if task is None:
            return

        if not task.done():
            # Still waiting for the end of startup, so it holds nothing yet.
            task.cancel()

            with suppress(asyncio.CancelledError):
                await task

            return

        if task.cancelled() or task.exception() is not None:
            return

        _PROCESS.release(freeze=self.freeze_heap, interval=self.switch_interval)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _SettleShutdown(LifecycleHook):
    """Undo the settle, so a process that runs several scopes (a test session) keeps none."""

    startup: _SettleStartup

    # ....................... #

    async def __call__(self, ctx: "ExecutionContext") -> None:
        await self.startup.restore(ctx)


# ....................... #


def interpreter_settle_lifecycle_step(
    *,
    freeze_heap: bool = True,
    switch_interval: timedelta | None = None,
    step_id: StrKey = "interpreter_settle",
) -> LifecycleStep:
    """Build a step that settles the interpreter once lifecycle startup has finished.

    It runs after **every** step's startup, wherever it sits in the plan: its startup hook
    starts a task that waits for the end of startup, so what later waves build is frozen
    too. That task runs on the loop's next turn after startup, which is normally before
    the host serves; a request that arrives first waits out the one collection.

    - *freeze_heap* collects once, then calls :func:`gc.freeze`. A full collection then
      walks only the objects made since startup.
    - *switch_interval*, when set, is passed to :func:`sys.setswitchinterval`. Shorten it
      when a thread holds the interpreter for long, such as pure-Python work offloaded to
      a thread pool; with no such thread it changes nothing.

    Both are **process-global**. Shutdown undoes them once the last scope that settled
    closes, whatever order the scopes close in: it unfreezes the heap unless the
    application had frozen it first, and restores the switch interval from before the
    first. While scopes overlap, the switch interval is the one set last.

    :raises CoreException: ``configuration`` when *switch_interval* is not positive, or
        when the step would change nothing.
    """

    if switch_interval is not None and switch_interval.total_seconds() <= 0:
        raise exc.configuration("Switch interval must be positive")

    if not freeze_heap and switch_interval is None:
        raise exc.configuration(
            "Interpreter settle changes nothing: set freeze_heap or switch_interval"
        )

    startup = _SettleStartup(
        freeze_heap=freeze_heap,
        switch_interval=(switch_interval.total_seconds() if switch_interval is not None else None),
    )

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=_SettleShutdown(startup=startup),
    )
