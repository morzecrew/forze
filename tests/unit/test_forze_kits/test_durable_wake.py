"""The recovery loop starts a run when it is recorded, or when it comes due.

# covers: durable_recovery_background_lifecycle_step
# covers: DurableFunctionRunner.enqueue
# covers: DurableFunctionRunner.run_now
# covers: MockDurableRunWakes
# covers: BackgroundLoopControl.sleep_or_stop
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from itertools import pairwise
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest

from forze.application.contracts.durable.function import DurableCoalesceDue, DurableRunWake
from forze.application.execution import DepsRegistry, ExecutionContext, ExecutionRuntime
from forze.application.execution.background import BackgroundLoopControl
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    durable_recovery_background_lifecycle_step,
)
from forze_kits.integrations.durable import lifecycle as lifecycle_mod
from forze_kits.integrations.durable.lifecycle import _DurableRecoveryBackgroundStartup
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.durable import MockDurableRunStore

# ----------------------- #

_INTERVAL = timedelta(hours=1)
"""Long enough that a run started within a test was started by something else."""


async def _body(ctx: ExecutionContext, input_json: dict[str, Any] | None) -> dict[str, Any]:
    return {}


def _runner() -> DurableFunctionRunner:
    registry = DurableFunctionRegistry()
    registry.register("load", _body)
    registry.register("draft", _body, queue="llm")

    return DurableFunctionRunner(registry=registry)


def _runtime(state: MockState) -> ExecutionRuntime:
    return ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule(state=state)).freeze())


async def _settle() -> None:
    """Past the startup sweep, and the one the listener asks for once it listens."""

    await asyncio.sleep(0.05)


async def _completes(state: MockState, run_id: str, within: float) -> bool:
    for _ in range(int(within / 0.01)):
        if state.durable_runs[run_id]["status"] == "completed":
            return True

        await asyncio.sleep(0.01)

    return False


# ....................... #


class TestWake:
    async def test_a_recorded_run_starts_without_waiting_for_the_interval(self) -> None:
        state = MockState()
        runner = _runner()
        step = durable_recovery_background_lifecycle_step(
            runner=runner, interval=_INTERVAL, wake=state.durable_wakes
        )
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await _settle()

            record = await runner.enqueue(ctx, "load")

            assert await _completes(state, record.run_id, within=2)
            await step.shutdown(ctx)

    async def test_without_a_wake_a_recorded_run_waits_for_the_interval(self) -> None:
        state = MockState()
        runner = _runner()
        step = durable_recovery_background_lifecycle_step(runner=runner, interval=_INTERVAL)
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await _settle()

            record = await runner.enqueue(ctx, "load")

            assert not await _completes(state, record.run_id, within=0.3)
            await step.shutdown(ctx)

    async def test_a_run_of_a_function_the_worker_does_not_claim_wakes_nothing(self) -> None:
        startup = _DurableRecoveryBackgroundStartup(
            runner=_runner(),
            interval=_INTERVAL,
            jitter=0.0,
            limit=5,
            max_batches_per_tick=1,
            max_concurrency=None,
        )
        startup.claimable = frozenset({"draft"})

        startup._heard("load")
        assert not startup.woken.is_set()

        startup._heard("draft")
        assert startup.woken.is_set()

        startup.woken.clear()
        startup._heard(None)
        assert startup.woken.is_set()

    async def test_a_failed_wake_source_is_listened_to_again(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lifecycle_mod, "_WAKE_RETRY_FIRST", 0.01)
        state = MockState()
        listens: list[int] = []

        class _Flaky:
            async def listen(self, wake: DurableRunWake) -> None:
                listens.append(len(listens))

                if len(listens) == 1:
                    raise ConnectionError("listener connection lost")

                await state.durable_wakes.listen(wake)

        runner = _runner()
        step = durable_recovery_background_lifecycle_step(
            runner=runner, interval=_INTERVAL, wake=_Flaky()
        )
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await asyncio.sleep(0.1)

            record = await runner.enqueue(ctx, "load")

            assert len(listens) == 2
            assert await _completes(state, record.run_id, within=2)
            await step.shutdown(ctx)

    async def test_a_failed_wake_source_is_retried_within_a_short_interval(self) -> None:
        state = MockState()
        listens: list[float] = []
        clock = asyncio.get_running_loop()

        class _Down:
            async def listen(self, wake: DurableRunWake) -> None:
                listens.append(clock.time())
                raise ConnectionError("listener connection lost")

        step = durable_recovery_background_lifecycle_step(
            runner=_runner(), interval=timedelta(seconds=0.2), wake=_Down()
        )
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await asyncio.sleep(1.0)
            await step.shutdown(ctx)

        # Never backed off past the 0.2 s interval the loop sweeps on anyway: about five
        # attempts in the second. A backoff starting at its 1 s floor makes one or two, a
        # second apart; the margins leave room for a loaded runner's pauses.
        assert len(listens) >= 3
        assert max(b - a for a, b in pairwise(listens)) < 0.8

    async def test_a_failing_sweep_waits_out_its_delay_whatever_it_hears(self) -> None:
        state = MockState()
        sweeps = 0

        async def failing(*args: Any, **kwargs: Any) -> int:
            nonlocal sweeps
            sweeps += 1
            # A run recorded during every sweep, while the store keeps failing it.
            state.durable_wakes.notify("load")
            raise RuntimeError("store down")

        step = durable_recovery_background_lifecycle_step(
            runner=_runner(),
            interval=timedelta(seconds=0.2),
            jitter=0.0,
            wake=state.durable_wakes,
        )
        runtime = _runtime(state)

        with patch.object(DurableFunctionRunner, "recover", failing):
            async with runtime.scope():
                ctx = runtime.get_context()
                await step.startup(ctx)
                await asyncio.sleep(0.5)
                await step.shutdown(ctx)

        assert 1 <= sweeps <= 5

    async def test_a_failing_tenant_waits_out_its_delay_whatever_it_hears(self) -> None:
        state = MockState()
        sweeps = 0

        async def failing(*args: Any, **kwargs: Any) -> int:
            nonlocal sweeps
            sweeps += 1
            state.durable_wakes.notify("load")
            raise RuntimeError("tenant store down")

        step = durable_recovery_background_lifecycle_step(
            runner=_runner(),
            interval=timedelta(seconds=0.2),
            jitter=0.0,
            tenants=lambda: [uuid4()],
            wake=state.durable_wakes,
        )
        runtime = _runtime(state)

        with patch.object(DurableFunctionRunner, "recover", failing):
            async with runtime.scope():
                ctx = runtime.get_context()
                await step.startup(ctx)
                await asyncio.sleep(0.5)
                await step.shutdown(ctx)

        assert 1 <= sweeps <= 5

    async def test_a_listener_that_fails_on_its_first_wake_is_not_left_registered(self) -> None:
        state = MockState()

        def refuse(name: str | None) -> None:
            raise RuntimeError("callback failed")

        with pytest.raises(RuntimeError):
            await state.durable_wakes.listen(refuse)

        # A later run must not reach the abandoned callback.
        state.durable_wakes.notify("load")
        assert state.durable_wakes._listeners == {}

    async def test_shutdown_stops_the_listener_too(self) -> None:
        state = MockState()
        step = durable_recovery_background_lifecycle_step(
            runner=_runner(), interval=_INTERVAL, wake=state.durable_wakes
        )
        runtime = _runtime(state)
        heard: list[str | None] = []

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await _settle()
            await step.shutdown(ctx)

        # The loop's listener is gone: only this one hears the next run.
        listener = asyncio.create_task(state.durable_wakes.listen(heard.append))
        await asyncio.sleep(0)
        state.durable_wakes.notify("load")
        listener.cancel()
        await asyncio.gather(listener, return_exceptions=True)

        assert heard == [None, "load"]
        assert state.durable_wakes._listeners == {}


# ....................... #


class TestDue:
    async def test_a_delayed_run_starts_when_due_rather_than_at_the_interval(self) -> None:
        state = MockState()
        runner = _runner()
        step = durable_recovery_background_lifecycle_step(runner=runner, interval=_INTERVAL)
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            record = await runner.enqueue(ctx, "load", run_in=timedelta(seconds=0.2))
            await step.startup(ctx)

            assert not await _completes(state, record.run_id, within=0.1)
            assert await _completes(state, record.run_id, within=2)
            await step.shutdown(ctx)

    async def test_a_retry_recorded_elsewhere_wakes_a_worker_to_start_it_when_due(
        self,
    ) -> None:
        state = MockState()
        runner = _runner()
        store = MockDurableRunStore(state=state)
        step = durable_recovery_background_lifecycle_step(
            runner=runner, interval=_INTERVAL, wake=state.durable_wakes
        )
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            # Claimed by another process, which then fails it into a retry.
            record = await store.enqueue("load", input_json=None, wake=False)
            claimed = await store.begin(record.run_id, lease_for=timedelta(minutes=5))
            assert claimed is not None
            await step.startup(ctx)
            await _settle()

            # The worker sleeps for the interval: nothing it can claim is due or delayed.
            await store.mark_retry(
                record.run_id,
                error="blip",
                available_at=utcnow() + timedelta(seconds=0.2),
                fence=claimed.attempts,
            )

            assert not await _completes(state, record.run_id, within=0.1)
            assert await _completes(state, record.run_id, within=2)
            await step.shutdown(ctx)

    async def test_a_run_due_while_a_batch_executes_starts_after_it(self) -> None:
        async def slow(ctx: ExecutionContext, input_json: dict[str, Any] | None) -> None:
            await asyncio.sleep(0.3)

        registry = DurableFunctionRegistry()
        registry.register("slow", slow)
        registry.register("load", _body)
        runner = DurableFunctionRunner(registry=registry)
        state = MockState()
        step = durable_recovery_background_lifecycle_step(runner=runner, interval=_INTERVAL)
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            await runner.enqueue(ctx, "slow")
            # Not due when the sweep claims "slow", due before "slow" finishes.
            record = await runner.enqueue(ctx, "load", run_in=timedelta(seconds=0.1))
            await step.startup(ctx)

            assert await _completes(state, record.run_id, within=1.5)
            await step.shutdown(ctx)

    async def test_a_tenant_drained_late_does_not_delay_another_tenants_due_run(self) -> None:
        state = MockState()
        runner = _runner()
        early, slow = uuid4(), uuid4()
        recover = DurableFunctionRunner.recover

        async def slow_for_one(self: DurableFunctionRunner, ctx: Any, **kwargs: Any) -> int:
            tenant = ctx.inv_ctx.get_tenant()

            if tenant is not None and tenant.tenant_id == slow:
                await asyncio.sleep(0.6)

            return await recover(self, ctx, **kwargs)

        step = durable_recovery_background_lifecycle_step(
            runner=runner, interval=_INTERVAL, jitter=0.0, tenants=lambda: [early, slow]
        )
        runtime = _runtime(state)

        with patch.object(DurableFunctionRunner, "recover", slow_for_one):
            async with runtime.scope():
                ctx = runtime.get_context()
                record = await runner.enqueue(
                    ctx, "load", tenant_id=early, run_in=timedelta(seconds=1)
                )
                await step.startup(ctx)

                # Due 1 s after enqueue; the slow tenant's 0.6 s must not be added to that.
                assert await _completes(state, record.run_id, within=1.35)
                await step.shutdown(ctx)

    async def test_a_debounced_run_starts_a_delay_after_the_last_submit(self) -> None:
        state = MockState()
        runner = _runner()
        step = durable_recovery_background_lifecycle_step(
            runner=runner, interval=_INTERVAL, wake=state.durable_wakes
        )
        runtime = _runtime(state)
        delay = timedelta(seconds=0.2)

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await _settle()

            def submit() -> Any:
                return runner.enqueue(
                    ctx,
                    "load",
                    coalesce_key="k",
                    run_in=delay,
                    coalesce_due=DurableCoalesceDue.REPLACE,
                )

            first = await submit()
            await asyncio.sleep(0.15)
            again = await submit()

            assert again.run_id == first.run_id
            # The first submit alone would have been due by now.
            assert not await _completes(state, first.run_id, within=0.1)
            assert await _completes(state, first.run_id, within=2)
            await step.shutdown(ctx)


# ....................... #


class TestRunNow:
    async def test_run_now_announces_nothing_and_enqueue_announces_its_run(self) -> None:
        state = MockState()
        runner = _runner()
        runtime = _runtime(state)
        heard: list[str | None] = []
        listener = asyncio.create_task(state.durable_wakes.listen(heard.append))
        await asyncio.sleep(0)

        async with runtime.scope():
            ctx = runtime.get_context()
            await runner.run_now(ctx, "load")
            await runner.enqueue(ctx, "draft")

        listener.cancel()
        await asyncio.gather(listener, return_exceptions=True)

        assert heard == [None, "draft"]

    async def test_a_joined_run_is_announced_under_its_own_function(self) -> None:
        state = MockState()
        runner = _runner()
        runtime = _runtime(state)
        heard: list[str | None] = []
        listener = asyncio.create_task(state.durable_wakes.listen(heard.append))
        await asyncio.sleep(0)

        async with runtime.scope():
            ctx = runtime.get_context()
            await runner.enqueue(ctx, "load", coalesce_key="k", run_in=timedelta(hours=1))
            # Coalesce keys are not per function: another function's submit joins the run.
            await runner.enqueue(
                ctx, "draft", coalesce_key="k", coalesce_due=DurableCoalesceDue.SOONER
            )

        listener.cancel()
        await asyncio.gather(listener, return_exceptions=True)

        assert heard == [None, "load", "load"]

    async def test_a_due_mode_named_by_its_string_is_honoured(self) -> None:
        state = MockState()
        runner = _runner()
        runtime = _runtime(state)

        async with runtime.scope():
            ctx = runtime.get_context()
            # "keep" is the default by another spelling, so it needs no key.
            await runner.enqueue(ctx, "load", coalesce_due="keep")  # type: ignore[arg-type]
            waiting = await runner.enqueue(ctx, "load", coalesce_key="k", run_in=timedelta(hours=1))
            pulled = await runner.enqueue(
                ctx,
                "load",
                coalesce_key="k",
                coalesce_due="sooner",  # type: ignore[arg-type]
            )

            with pytest.raises(CoreException) as caught:
                await runner.enqueue(
                    ctx,
                    "load",
                    coalesce_key="k",
                    coalesce_due="later",  # type: ignore[arg-type]
                )

        assert pulled.run_id == waiting.run_id
        assert pulled.available_at is None
        assert caught.value.kind.value == "validation"

    async def test_a_due_mode_without_a_coalesce_key_is_refused(self) -> None:
        state = MockState()
        runtime = _runtime(state)

        async with runtime.scope():
            with pytest.raises(CoreException) as caught:
                await _runner().enqueue(
                    runtime.get_context(), "load", coalesce_due=DurableCoalesceDue.SOONER
                )

        assert caught.value.kind.value == "validation"


# ....................... #


class TestLoopControlWake:
    async def test_a_wake_ends_the_sleep_without_reading_as_a_stop(self) -> None:
        control = BackgroundLoopControl(name="t")
        control.arm()
        wake = asyncio.Event()
        clock = asyncio.get_running_loop()

        asyncio.get_running_loop().call_later(0.05, wake.set)
        started = clock.time()

        assert await control.sleep_or_stop(10.0, wake=wake) is False
        assert clock.time() - started < 1.0

    async def test_a_stop_still_ends_the_sleep_as_a_stop(self) -> None:
        control = BackgroundLoopControl(name="t")
        control.arm()

        asyncio.get_running_loop().call_later(0.05, control.request_stop)

        assert await control.sleep_or_stop(10.0, wake=asyncio.Event()) is True
