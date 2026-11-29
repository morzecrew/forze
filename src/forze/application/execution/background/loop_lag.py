"""How late the event loop wakes a timed wait, as a lifecycle step.

One timed wait at a time, so a sample's lateness is how long something else held the
loop: a callback that ran long, a garbage collection, a thread holding the interpreter.
Every coroutine on the loop waited that long on top of its own work.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import TYPE_CHECKING, Final, final

import attrs

from forze.application._logger import logger
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.base.exceptions import exc
from forze.base.primitives import StrKey

from .periodic import periodic_lifecycle_step

if TYPE_CHECKING:
    from opentelemetry.metrics import Histogram, Meter

    from forze.application.execution.context import ExecutionContext

# ----------------------- #

__all__ = [
    "EVENT_LOOP_LAG_HISTOGRAM",
    "loop_lag_lifecycle_step",
]

EVENT_LOOP_LAG_HISTOGRAM = "forze.event_loop.lag"

_STALL_REPORT_SECONDS: Final[float] = 60.0
"""How often stalls seen since the last report are logged, when there were any."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _LagSampler:
    """Time each wait between ticks, record its lateness, and log the stalls."""

    every: float
    stall: float
    lag: Histogram

    last: float | None = attrs.field(default=None, init=False)
    window_start: float = attrs.field(default=0.0, init=False)
    stalls: int = attrs.field(default=0, init=False)
    longest: float = attrs.field(default=0.0, init=False)

    # ....................... #

    async def tick(self) -> None:
        clock = asyncio.get_running_loop()
        now = clock.time()

        if self.last is None:
            self.window_start = now

        else:
            late = max(now - self.last - self.every, 0.0)
            self.lag.record(late * 1000)

            if late >= self.stall:
                self.stalls += 1
                self.longest = max(self.longest, late)

            if now - self.window_start >= _STALL_REPORT_SECONDS:
                self._report(now)

        self.last = clock.time()

    # ....................... #

    def _report(self, now: float) -> None:
        if self.stalls:
            logger.warning(
                "Event loop stalled %s time(s) in %.0fs, longest %.1f ms",
                self.stalls,
                now - self.window_start,
                self.longest * 1000,
            )

        self.window_start = now
        self.stalls = 0
        self.longest = 0.0


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _FreshStart(LifecycleHook):
    """Forget the last wake and the unreported stalls before the loop starts, so a scope
    run again in the same process neither records the time between the two as lag nor
    reports the previous run's stalls."""

    sampler: _LagSampler
    start: LifecycleHook

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        self.sampler.last = None
        self.sampler.stalls = 0
        self.sampler.longest = 0.0
        await self.start(ctx)


# ....................... #


def loop_lag_lifecycle_step(
    *,
    every: timedelta = timedelta(milliseconds=50),
    stall: timedelta = timedelta(milliseconds=50),
    meter: Meter | None = None,
    step_id: StrKey = "loop_lag",
) -> LifecycleStep:
    """Build a background step that measures how late the event loop wakes a timed wait.

    Every *every* it waits once and records how much later than asked it woke, in
    milliseconds, on the ``forze.event_loop.lag`` histogram. A wake *stall* or more late is
    a stall: once a minute, when there were any, a warning logs how many and the longest.

    The histogram is created on *meter*, or on the global ``forze`` meter. The loop stops
    with the scope's other background loops.

    :raises CoreException: ``configuration`` when *every* or *stall* is not positive.
    """

    if stall.total_seconds() <= 0:
        raise exc.configuration("Loop lag stall threshold must be positive")

    if meter is None:
        from opentelemetry import metrics

        meter = metrics.get_meter("forze")

    sampler = _LagSampler(
        every=every.total_seconds(),
        stall=stall.total_seconds(),
        lag=meter.create_histogram(
            EVENT_LOOP_LAG_HISTOGRAM,
            unit="ms",
            description="How late the event loop woke a timed wait, in milliseconds.",
        ),
    )

    step = periodic_lifecycle_step(
        tick=sampler.tick,
        interval=every,
        name="loop_lag",
        step_id=step_id,
    )

    return attrs.evolve(step, startup=_FreshStart(sampler=sampler, start=step.startup))
