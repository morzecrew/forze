"""Unit tests for the background-loop registry.

# covers: forze.application.execution.context.drainable.Drainables

Every background lifecycle step owns a task that runs for the life of the process, and nothing
outside the step could reach it — so shutdown could only ever cancel it, mid-work, whatever the
work was. The registry is how the runtime asks a loop to stop *between* units of work instead,
before teardown begins and while its clients are still open.
"""

from __future__ import annotations

import asyncio
from contextlib import suppress
from datetime import timedelta
from typing import final
from unittest.mock import MagicMock, patch

import attrs
import pytest

from forze.application.execution import DepsRegistry, ExecutionRuntime
from forze.application.execution.background import BackgroundLoopControl
from forze.application.execution.context import DrainableLoop, Drainables
from forze.application.execution.context import drainable as drainable_mod
from forze_mock import MockDepsModule

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class _FakeLoop:
    """A loop that records how it was asked to stop."""

    name: str
    stops: int = attrs.field(default=0, init=False)
    hangs: bool = False
    raises: bool = False

    @property
    def loop_name(self) -> str:
        return self.name

    async def stop(self, *, deadline: float) -> bool:
        self.stops += 1

        if self.raises:
            raise RuntimeError("wedged")

        if self.hangs:
            await asyncio.sleep(30)

        return True


# ----------------------- #


@pytest.mark.asyncio
async def test_every_registered_loop_is_stopped() -> None:
    registry = Drainables()
    loops = [_FakeLoop(name=f"loop-{i}") for i in range(3)]

    for one in loops:
        registry.register(one)

    result = await registry.stop_all(grace=1.0)
    assert result.count == 3
    assert result.clean == tuple(loops)  # WHICH loops, not merely how many
    assert [one.stops for one in loops] == [1, 1, 1]


@pytest.mark.asyncio
async def test_loops_stop_concurrently_not_one_after_another() -> None:
    # These are independent workers on independent backends: a relay draining its outbox has
    # no reason to wait for a consumer to finish its message. Sequential stops would multiply
    # the shutdown budget by the number of loops.
    started = asyncio.Event()
    release = asyncio.Event()

    @final
    @attrs.define(slots=True, kw_only=True)
    class _Blocking:
        name: str

        @property
        def loop_name(self) -> str:
            return self.name

        async def stop(self, *, deadline: float) -> bool:
            started.set()
            await release.wait()
            return True

    fast = _FakeLoop(name="fast")
    registry = Drainables()
    registry.register(_Blocking(name="slow"))
    registry.register(fast)

    sweep = asyncio.create_task(registry.stop_all(grace=5.0))
    await started.wait()

    # The slow loop is still stopping, and the fast one has already been asked.
    assert fast.stops == 1

    release.set()
    assert (await sweep).count == 2


@pytest.mark.asyncio
async def test_a_wedged_loop_is_cancelled_and_the_others_still_stop() -> None:
    # Teardown must not hang on one loop that will not come back.
    wedged = _FakeLoop(name="wedged", hangs=True)
    healthy = _FakeLoop(name="healthy")

    registry = Drainables()
    registry.register(wedged)
    registry.register(healthy)

    stopped = await registry.stop_all(grace=0.05)

    assert stopped.count == 1  # only the healthy one stopped cleanly
    assert stopped.clean == (healthy,)  # the wedged loop is NOT reported clean
    assert wedged.stops == 1  # it was asked


@pytest.mark.asyncio
async def test_a_retried_stop_after_cancellation_does_not_report_the_loop_clean() -> None:
    control = BackgroundLoopControl(name="stuck", stop_grace=timedelta(seconds=5))
    control.arm()
    control.task = asyncio.create_task(asyncio.sleep(30))

    registry = Drainables()
    registry.register(control)

    first = await registry.stop_all(grace=0.05)
    second = await registry.stop_all(grace=0.05)

    assert control.task is not None and control.task.cancelled()
    assert first.clean == ()
    assert second.clean == ()


@pytest.mark.asyncio
async def test_cancelling_a_stop_also_cancels_the_loop() -> None:
    control = BackgroundLoopControl(name="stuck", stop_grace=timedelta(seconds=5))
    control.arm()
    control.task = asyncio.create_task(asyncio.sleep(30))

    clock = asyncio.get_running_loop()
    stopper = asyncio.create_task(control.stop(deadline=clock.time() + 5))
    await asyncio.sleep(0)
    stopper.cancel()

    with suppress(asyncio.CancelledError):
        await stopper

    assert control.task.cancelled()


@pytest.mark.asyncio
async def test_a_failing_loop_is_isolated_and_never_silent() -> None:
    broken = _FakeLoop(name="broken", raises=True)
    healthy = _FakeLoop(name="healthy")

    registry = Drainables()
    registry.register(broken)
    registry.register(healthy)

    logger_mock = MagicMock()

    with patch("forze.application.execution.context.drainable.logger", logger_mock):
        stopped = await registry.stop_all(grace=1.0)

    assert stopped.count == 1  # the healthy loop is unaffected by the broken one
    assert stopped.clean == (healthy,)
    assert healthy.stops == 1
    logger_mock.error.assert_called_once()  # ...and the failure is reported, not swallowed


@pytest.mark.asyncio
async def test_an_empty_registry_costs_nothing() -> None:
    assert (await Drainables().stop_all(grace=1.0)).count == 0


@pytest.mark.asyncio
async def test_the_runtime_stops_registered_loops_at_shutdown() -> None:
    # And does so *before* lifecycle teardown, so a loop whose graceful stop needs its database
    # — the outbox relay's drain — still has an open pool. Reverse-wave hook ordering could
    # never guarantee that.
    loop = _FakeLoop(name="relay")
    runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

    async with runtime.scope():
        runtime.get_context().drainables.register(loop)

    assert loop.stops == 1


def test_the_fake_satisfies_the_protocol() -> None:
    assert isinstance(_FakeLoop(name="x"), DrainableLoop)


@pytest.mark.asyncio
async def test_a_loop_swallowing_cancellation_cannot_hold_stop_all_past_grace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A loop that suppresses CancelledError must not wedge shutdown past the budget.
    monkeypatch.setattr(
        drainable_mod,
        "DRAINABLE_STOP_CANCEL_GRACE_SECONDS",
        0.02,
        raising=False,
    )
    release = asyncio.Event()
    cancelled = asyncio.Event()

    @final
    @attrs.define(slots=True, kw_only=True)
    class _Stubborn:
        name: str
        task: asyncio.Task[bool] | None = attrs.field(default=None, init=False)

        @property
        def loop_name(self) -> str:
            return self.name

        async def stop(self, *, deadline: float) -> bool:
            self.task = asyncio.current_task()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()
            return False

    stubborn = _Stubborn(name="stubborn")
    healthy = _FakeLoop(name="healthy")
    registry = Drainables()
    registry.register(stubborn)
    registry.register(healthy)

    logger_mock = MagicMock()
    clock = asyncio.get_running_loop()
    started_at = clock.time()

    try:
        with patch("forze.application.execution.context.drainable.logger", logger_mock):
            stopped = await asyncio.wait_for(registry.stop_all(grace=0.01), timeout=0.5)
    finally:
        release.set()
        if stubborn.task is not None:
            with suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(stubborn.task, timeout=0.5)

    elapsed = clock.time() - started_at
    assert elapsed < 0.5
    assert stopped.count == 1
    assert stopped.clean == (healthy,)
    assert cancelled.is_set()
    assert any("stubborn" in str(call) for call in logger_mock.warning.call_args_list)
    assert any("stubborn" in str(call) for call in logger_mock.error.call_args_list)


@pytest.mark.asyncio
async def test_cancelling_stop_all_propagates_despite_a_stubborn_loop() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    loop_task: asyncio.Task[bool] | None = None

    @final
    @attrs.define(slots=True, kw_only=True)
    class _Swallowing:
        name: str

        @property
        def loop_name(self) -> str:
            return self.name

        async def stop(self, *, deadline: float) -> bool:
            nonlocal loop_task
            loop_task = asyncio.current_task()
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await release.wait()
            return False

    registry = Drainables()
    registry.register(_Swallowing(name="swallow"))

    sweep = asyncio.create_task(registry.stop_all(grace=5.0))
    await started.wait()
    sweep.cancel()

    try:
        with pytest.raises(asyncio.CancelledError):
            await sweep
    finally:
        release.set()
        if loop_task is not None:
            with suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(loop_task, timeout=0.5)


@pytest.mark.asyncio
async def test_cancelling_stop_all_during_unwind_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        drainable_mod,
        "DRAINABLE_STOP_CANCEL_GRACE_SECONDS",
        5.0,
        raising=False,
    )
    cancelled = asyncio.Event()
    release = asyncio.Event()
    loop_task: asyncio.Task[bool] | None = None

    @final
    @attrs.define(slots=True, kw_only=True)
    class _Stubborn:
        name: str

        @property
        def loop_name(self) -> str:
            return self.name

        async def stop(self, *, deadline: float) -> bool:
            nonlocal loop_task
            loop_task = asyncio.current_task()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()
            return False

    registry = Drainables()
    registry.register(_Stubborn(name="stubborn"))

    sweep = asyncio.create_task(registry.stop_all(grace=0.01))
    await asyncio.wait_for(cancelled.wait(), timeout=0.5)
    sweep.cancel()

    try:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(sweep, timeout=0.5)
    finally:
        release.set()
        if loop_task is not None:
            with suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(loop_task, timeout=0.5)


@pytest.mark.asyncio
async def test_a_late_failure_of_an_abandoned_stop_is_logged_with_its_loop_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        drainable_mod,
        "DRAINABLE_STOP_CANCEL_GRACE_SECONDS",
        0.02,
        raising=False,
    )
    release = asyncio.Event()
    cancelled = asyncio.Event()
    error = RuntimeError("late boom")
    loop_task: asyncio.Task[bool] | None = None

    @final
    @attrs.define(slots=True, kw_only=True)
    class _LateFailing:
        name: str

        @property
        def loop_name(self) -> str:
            return self.name

        async def stop(self, *, deadline: float) -> bool:
            nonlocal loop_task
            loop_task = asyncio.current_task()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()
                raise error from None

    registry = Drainables()
    registry.register(_LateFailing(name="late-fail"))

    logger_mock = MagicMock()
    with patch("forze.application.execution.context.drainable.logger", logger_mock):
        stopped = await asyncio.wait_for(registry.stop_all(grace=0.01), timeout=0.5)
        assert stopped.count == 0
        await asyncio.wait_for(cancelled.wait(), timeout=0.2)
        release.set()
        assert loop_task is not None
        with suppress(RuntimeError):
            await asyncio.wait_for(loop_task, timeout=0.5)
        await asyncio.sleep(0)

    assert any(
        "late-fail" in str(call) and call.kwargs.get("exc_info") is error
        for call in logger_mock.error.call_args_list
    )


@pytest.mark.asyncio
async def test_abandoned_stop_callbacks_ignore_clean_and_cancelled_completions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        drainable_mod,
        "DRAINABLE_STOP_CANCEL_GRACE_SECONDS",
        0.02,
        raising=False,
    )
    release = asyncio.Event()
    cancelled = asyncio.Event()
    tasks: list[asyncio.Task[bool]] = []

    @final
    @attrs.define(slots=True, kw_only=True)
    class _Abandoned:
        name: str
        fail: bool

        @property
        def loop_name(self) -> str:
            return self.name

        async def stop(self, *, deadline: float) -> bool:
            task = asyncio.current_task()
            assert task is not None
            tasks.append(task)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()
                if self.fail:
                    raise
            return False

    registry = Drainables()
    registry.register(_Abandoned(name="clean-exit", fail=False))
    registry.register(_Abandoned(name="cancelled-exit", fail=True))

    logger_mock = MagicMock()
    with patch("forze.application.execution.context.drainable.logger", logger_mock):
        stopped = await asyncio.wait_for(registry.stop_all(grace=0.01), timeout=0.5)
        assert stopped.count == 0
        await asyncio.wait_for(cancelled.wait(), timeout=0.2)
        release.set()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=0.5)
        await asyncio.sleep(0)

    assert all(call.kwargs.get("exc_info") is None for call in logger_mock.error.call_args_list)
