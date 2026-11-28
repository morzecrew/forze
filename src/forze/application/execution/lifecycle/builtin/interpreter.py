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
from contextlib import suppress
from datetime import timedelta
from typing import TYPE_CHECKING, final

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
class _SettleStartup(LifecycleHook):
    """Settle the interpreter as soon as every step's startup has returned."""

    freeze_heap: bool
    switch_interval: float | None

    task: asyncio.Task[None] | None = attrs.field(default=None, init=False)
    """Waits for the end of startup, then settles."""

    froze: bool = attrs.field(default=False, init=False)
    """This step froze the heap, so its shutdown unfreezes it."""

    previous_interval: float | None = attrs.field(default=None, init=False)
    """The switch interval before this step changed it, restored at shutdown."""

    # ....................... #

    async def __call__(self, ctx: "ExecutionContext") -> None:
        if self.task is not None and not self.task.done():
            return

        self.task = asyncio.create_task(self._settle(ctx), name="interpreter_settle")

    # ....................... #

    async def _settle(self, ctx: "ExecutionContext") -> None:
        # After every step's startup, not in a wave of its own: what later waves build is
        # part of the heap worth freezing.
        await ctx.lifecycle.wait_started()

        if self.freeze_heap:
            # Collected first, so the frozen heap holds no garbage. Only a freeze made here is
            # undone at shutdown; one the application made itself stays.
            gc.collect()
            self.froze = gc.get_freeze_count() == 0
            gc.freeze()

        if self.switch_interval is not None:
            self.previous_interval = sys.getswitchinterval()
            sys.setswitchinterval(self.switch_interval)

        logger.info(
            "Interpreter settled: %s object(s) frozen, switch interval %.4fs",
            gc.get_freeze_count(),
            sys.getswitchinterval(),
        )

    # ....................... #

    async def restore(self) -> None:
        """Stop a settle still waiting, and undo the one that ran."""

        if self.task is not None and not self.task.done():
            self.task.cancel()

            with suppress(asyncio.CancelledError):
                await self.task

        self.task = None

        if self.froze:
            gc.unfreeze()
            self.froze = False

        if self.previous_interval is not None:
            sys.setswitchinterval(self.previous_interval)
            self.previous_interval = None


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _SettleShutdown(LifecycleHook):
    """Undo the settle, so a process that runs several scopes (a test session) keeps none."""

    startup: _SettleStartup

    # ....................... #

    async def __call__(self, ctx: "ExecutionContext") -> None:
        await self.startup.restore()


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

    Both are **process-global**. Shutdown undoes them: it unfreezes the heap unless the
    application had already frozen it, and restores the previous switch interval.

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
