"""Renews each deployment leg's key-exchange evidence before it expires."""

import asyncio
from contextlib import suppress
from typing import TYPE_CHECKING, Final, final

import attrs

from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.contracts.transport.evidence import PROBE_TIMEOUT

from ...background import BackgroundLoopControl

if TYPE_CHECKING:
    from forze.application.execution.context import ExecutionContext

# ----------------------- #

TRANSPORT_REPROBE_STEP: Final = "crypto.transport_reprobe"


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _ReprobeStartup(LifecycleHook):
    control: BackgroundLoopControl

    async def __call__(self, ctx: "ExecutionContext") -> None:
        evidence = transport_guard_of(ctx.deps).evidence

        if evidence is None or self.control.running:
            return

        self.control.arm()
        # A quarter of the TTL, so a leg is renewed between half of it and three quarters.
        interval = evidence.policy.evidence_ttl.total_seconds() / 4

        async def tick() -> None:
            # Asked at once, so the loop knows when the first record lapses.
            delay = 0.0

            while not await self.control.sleep_or_stop(delay):
                lapse = evidence.reprobe_due()
                # A record that lapses sooner is folded again as it lapses, not a tick later.
                delay = interval if lapse is None else min(interval, lapse.total_seconds())

        self.control.task = asyncio.create_task(tick(), name=self.control.loop_name)
        ctx.drainables.register(self.control)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _ReprobeShutdown(LifecycleHook):
    control: BackgroundLoopControl

    async def __call__(self, ctx: "ExecutionContext") -> None:
        clock = asyncio.get_running_loop()
        deadline = clock.time() + PROBE_TIMEOUT
        await self.control.stop(deadline=deadline)
        evidence = transport_guard_of(ctx.deps).evidence

        if evidence is None:
            return

        # Each probe ends within its own bound; a thread cannot be cancelled, only waited for.
        idle = asyncio.Event()

        def wake() -> None:
            # The last probe may end after this loop has closed.
            with suppress(RuntimeError):
                clock.call_soon_threadsafe(idle.set)

        evidence.when_idle(wake)

        with suppress(TimeoutError):
            await asyncio.wait_for(idle.wait(), max(deadline - clock.time(), 0.0))


def transport_reprobe_lifecycle_step() -> LifecycleStep:
    """The step that renews key-exchange evidence: a loop ticking every quarter of the evidence
    TTL, and as a record lapses sooner, started at startup and stopped, with the probes in
    flight, at shutdown."""

    control = BackgroundLoopControl(name=TRANSPORT_REPROBE_STEP)

    return LifecycleStep(
        id=TRANSPORT_REPROBE_STEP,
        startup=_ReprobeStartup(control=control),
        shutdown=_ReprobeShutdown(control=control),
    )
