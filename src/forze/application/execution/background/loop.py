"""Stop signal and bounded teardown for a background poll/consume loop.

Every background lifecycle step — kits or edge — owns one of these. It is what turns *"cancel
the task"* into *"ask the loop to stop between units of work, then wait for it"* — the
difference between a consumer that acks the message it was handling and one that leaves it to
be redelivered.

The loop still decides *where* its unit boundaries are (after a tick, after an ack, after a
commit); this only supplies the signal, the interruptible sleep, and the bounded stop. The
control's ``loop_name``/``stop`` surface satisfies
:class:`~forze.application.execution.context.drainable.DrainableLoop`, so a step that owns one
can register it (or itself, delegating) in ``ctx.drainables`` directly.
"""

from __future__ import annotations

import asyncio
from contextlib import suppress
from datetime import timedelta
from typing import Final, final

import attrs

from forze.application._logger import logger
from forze.base.exceptions import exc

# ----------------------- #

DEFAULT_STOP_GRACE_SECONDS: Final[float] = 5.0
"""Budget a background step's own shutdown hook gives its loop to reach a stopping point.

Only the fallback for a hand-driven lifecycle: the runtime stops every registered loop before
teardown and supplies its own deadline, so this is what a step falls back on when nobody did.
"""

STOP_CANCEL_GRACE_SECONDS: Final[float] = 1.0
"""Unwind window after cancelling an overrunning loop before a direct ``stop()`` caller
gives up, so a loop that suppresses ``CancelledError`` cannot hang lifecycle teardown."""


@attrs.define(slots=True)
class _Shutdown:
    """Shutdown record for one loop task: cancellation latch and observer state."""

    task: asyncio.Task[None]
    cancel_requested: bool = False
    observed: bool = False
    error: BaseException | None = None


def _clean(task: asyncio.Task[None], record: _Shutdown) -> bool:
    return (
        record.observed
        and task.done()
        and not task.cancelled()
        and record.error is None
        and not record.cancel_requested
        and task.cancelling() == 0
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class BackgroundLoopControl:
    """The stop machinery for one background loop."""

    name: str
    """Identifies the loop in shutdown logs — ``queue_consumer:jobs``."""

    stop_grace: timedelta = timedelta(seconds=5)
    """How long the loop gets to reach its next unit boundary before it is cancelled outright.

    Cancelling is the backstop, not the plan: it costs whatever the loop was mid-way through.
    Bound by the caller's deadline as well, so this never extends the runtime's shutdown budget.
    """

    task: asyncio.Task[None] | None = attrs.field(default=None, init=False)
    """The running loop, or ``None`` before its first startup."""

    event: asyncio.Event | None = attrs.field(default=None, init=False, repr=False)
    """The stop signal. Created **fresh at every startup** — an event reused across scopes would
    still carry the previous shutdown's stop, and the next loop would exit before its first tick
    without ever saying so."""

    _shutdown: _Shutdown | None = attrs.field(default=None, init=False, repr=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.stop_grace.total_seconds() <= 0:
            raise exc.configuration("Stop grace must be positive")

    # ....................... #

    @property
    def loop_name(self) -> str:
        """Satisfies ``DrainableLoop`` for a hook that delegates to this control."""

        return self.name

    # ....................... #

    @property
    def running(self) -> bool:
        """Whether a loop task is currently alive."""

        return self.task is not None and not self.task.done()

    # ....................... #

    @property
    def stopping(self) -> bool:
        """Whether a stop has been requested. Loops check this at their unit boundaries."""

        return self.event is not None and self.event.is_set()

    # ....................... #

    def arm(self) -> asyncio.Event:
        """Arm a fresh stop signal. Call at startup, *after* the duplicate-startup guard.

        :returns: the armed event, so the startup hook can close its loop over a
            non-optional handle instead of re-reading the optional field.
        """

        self.event = asyncio.Event()
        self._shutdown = None

        return self.event

    # ....................... #

    def request_stop(self) -> None:
        """Ask the loop to stop at its next unit boundary, and wake it from any tick sleep."""

        if self.event is not None:
            self.event.set()

    # ....................... #

    async def sleep_or_stop(self, delay: float, *, wake: asyncio.Event | None = None) -> bool:
        """Wait out a tick interval; ``True`` when a stop was requested.

        Interruptible, so shutdown neither sits through a whole interval nor has to cancel the
        loop mid-tick to end it. *wake* ends the wait early too, for a loop told its next unit
        of work has arrived; the loop clears it before doing that work.
        """

        event = self.event

        if event is None:  # pragma: no cover - a loop always runs with an armed event
            await asyncio.sleep(delay)
            return False

        if wake is None:
            with suppress(TimeoutError):
                await asyncio.wait_for(event.wait(), timeout=delay)

            return event.is_set()

        waits = {asyncio.ensure_future(event.wait()), asyncio.ensure_future(wake.wait())}

        try:
            await asyncio.wait(waits, timeout=delay, return_when=asyncio.FIRST_COMPLETED)

        finally:
            for waiting in waits:
                waiting.cancel()

            await asyncio.gather(*waits, return_exceptions=True)

        return event.is_set()

    # ....................... #

    async def stop(self, *, deadline: float) -> bool:
        """Ask the loop to stop, wait for it, and cancel it if it overruns.

        Idempotent: the runtime stops loops before teardown and the step's own shutdown hook
        may ask again, so a second call on an already-stopped loop is a no-op. Returning before
        any ``await task`` is also what keeps that second call from raising ``CancelledError``
        out of a lifecycle hook — which would abort teardown of every remaining step.

        A retry reports the task's historical outcome, not a fresh clean: a loop cancelled or
        failed during its stop still reports ``False``, and a stop that requested cancellation
        latches that outcome even if the loop later returns normally. An externally cancelled
        loop that suppresses the cancellation also reports ``False``.

        Cancelling the stop call cancels the loop and propagates ``CancelledError``; the wait
        after a cancellation is bounded by ``STOP_CANCEL_GRACE_SECONDS``. A second cancellation
        during that unwind propagates immediately.

        A loop that fails with an exception is observed and logged once by this control; its
        exception is never propagated out of ``stop()``.

        :returns: ``True`` only when the loop task is done, was not cancelled, raised no
            exception, and no stop requested cancellation of it — it reached a unit boundary
            and stopped on its own.
        """

        task = self.task

        if task is None:
            return True

        record = self._record_for(task)

        if task.done():
            self._observe(record)
            return _clean(task, record)

        self.request_stop()

        clock = asyncio.get_running_loop()
        budget = min(self.stop_grace.total_seconds(), max(0.0, deadline - clock.time()))

        try:
            await asyncio.wait({task}, timeout=budget)
        except asyncio.CancelledError as cancelled:
            if task.done():
                self._observe(record)
                raise

            await self._cancel_and_unwind(task, record)

            if not task.done():
                logger.error(
                    "Background loop %s ignored cancellation and was abandoned",
                    self.name,
                )

            raise cancelled

        if task.done():
            self._observe(record)
            return _clean(task, record)

        logger.warning(
            "Background loop %s did not reach a stopping point within %.1fs; cancelling it "
            "mid-work",
            self.name,
            budget,
        )

        await self._cancel_and_unwind(task, record)

        if not task.done():
            logger.error(
                "Background loop %s ignored cancellation and was abandoned",
                self.name,
            )

        return False

    # ....................... #

    def _record_for(self, task: asyncio.Task[None]) -> _Shutdown:
        record = self._shutdown

        if record is None or record.task is not task:
            record = _Shutdown(task=task)
            self._shutdown = record

            def _on_done(_task: asyncio.Task[None], record: _Shutdown = record) -> None:
                self._observe(record)

            task.add_done_callback(_on_done)

        return record

    # ....................... #

    def _observe(self, record: _Shutdown) -> None:
        task = record.task

        if record.observed or not task.done():
            return

        record.observed = True

        if task.cancelled():
            return

        error = task.exception()
        record.error = error

        if error is not None:
            logger.error("Background loop %s failed", self.name, exc_info=error)

    # ....................... #

    async def _cancel_and_unwind(
        self,
        task: asyncio.Task[None],
        record: _Shutdown,
    ) -> None:
        if not task.done():
            record.cancel_requested = True
            task.cancel()
            await asyncio.wait({task}, timeout=STOP_CANCEL_GRACE_SECONDS)

        self._observe(record)
