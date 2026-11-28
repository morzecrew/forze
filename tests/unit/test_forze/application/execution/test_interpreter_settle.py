"""Unit tests for the interpreter settle step.

# covers: forze.application.execution.lifecycle.builtin.interpreter

The step freezes the heap startup built and may shorten the switch interval. Both are
process-global, so every test here also checks that the scope leaves neither behind.
"""

from __future__ import annotations

import asyncio
import gc
import sys
from collections.abc import Iterator
from datetime import timedelta

import attrs
import pytest

from forze.application.contracts.execution import LifecycleStep
from forze.application.execution import DepsRegistry, ExecutionRuntime, LifecyclePlan
from forze.application.execution.lifecycle.builtin import interpreter_settle_lifecycle_step
from forze.base.exceptions import CoreException
from forze_mock import MockDepsModule

# ----------------------- #


@pytest.fixture(autouse=True)
def _clean_interpreter() -> Iterator[None]:
    """Start unfrozen at the default interval, and leave it so even when a test fails."""

    gc.unfreeze()
    interval = sys.getswitchinterval()

    yield

    gc.unfreeze()
    sys.setswitchinterval(interval)


def _runtime(*steps: LifecycleStep) -> ExecutionRuntime:
    return ExecutionRuntime(
        deps=DepsRegistry.from_modules(MockDepsModule()).freeze(),
        lifecycle=LifecyclePlan.from_steps(*steps).freeze(),
    )


async def _settled() -> None:
    """Let the loop run the settle, which waits for the end of startup."""

    for _ in range(100):
        if gc.get_freeze_count():
            return

        await asyncio.sleep(0)

    pytest.fail("the heap was never frozen")


# ....................... #


@pytest.mark.asyncio
async def test_freezes_after_every_step_including_later_waves() -> None:
    # The settle step sits in the first wave; a step two waves later still builds part of
    # the heap worth freezing, so nothing may be frozen while it runs.
    frozen_during_last_step: list[int] = []

    async def first(_ctx: object) -> None:
        return None

    async def last(_ctx: object) -> None:
        await asyncio.sleep(0)
        frozen_during_last_step.append(gc.get_freeze_count())

    runtime = _runtime(
        interpreter_settle_lifecycle_step(),
        LifecycleStep(id="first", startup=first),
        LifecycleStep(id="last", startup=last, depends_on=("first",)),
    )

    async with runtime.scope():
        await _settled()
        assert gc.get_freeze_count() > 0

    assert frozen_during_last_step == [0]
    assert gc.get_freeze_count() == 0


@pytest.mark.asyncio
async def test_switch_interval_is_set_for_the_scope_and_restored() -> None:
    before = sys.getswitchinterval()
    runtime = _runtime(
        interpreter_settle_lifecycle_step(switch_interval=timedelta(microseconds=500))
    )

    async with runtime.scope():
        await _settled()
        assert sys.getswitchinterval() == pytest.approx(0.0005)

    assert sys.getswitchinterval() == before


@pytest.mark.asyncio
async def test_switch_interval_alone_leaves_the_heap_unfrozen() -> None:
    runtime = _runtime(
        interpreter_settle_lifecycle_step(
            freeze_heap=False, switch_interval=timedelta(milliseconds=1)
        )
    )

    async with runtime.scope():
        for _ in range(10):
            await asyncio.sleep(0)

        assert sys.getswitchinterval() == pytest.approx(0.001)
        assert gc.get_freeze_count() == 0


@pytest.mark.asyncio
async def test_a_freeze_the_application_made_survives_shutdown() -> None:
    gc.freeze()
    runtime = _runtime(interpreter_settle_lifecycle_step())

    async with runtime.scope():
        await _settled()

    assert gc.get_freeze_count() > 0


@pytest.mark.asyncio
async def test_failed_startup_never_settles() -> None:
    async def boom(_ctx: object) -> None:
        raise RuntimeError("startup failed")

    before = sys.getswitchinterval()
    runtime = _runtime(
        interpreter_settle_lifecycle_step(switch_interval=timedelta(milliseconds=1)),
        LifecycleStep(id="boom", startup=boom),
    )

    with pytest.raises(RuntimeError, match="startup failed"):
        async with runtime.scope():
            pass  # pragma: no cover - startup raises first

    for _ in range(10):
        await asyncio.sleep(0)

    assert gc.get_freeze_count() == 0
    assert sys.getswitchinterval() == before


# ....................... #


async def _turns(n: int = 20) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


@attrs.define(slots=True)
class _OpenScope:
    """A runtime scope held open on its own task, so scopes can close in any order."""

    runtime: ExecutionRuntime
    _leave: asyncio.Event = attrs.field(factory=asyncio.Event)
    _task: asyncio.Task[None] | None = None

    async def open(self) -> None:
        entered = asyncio.Event()

        async def hold() -> None:
            async with self.runtime.scope():
                entered.set()
                await self._leave.wait()

        self._task = asyncio.create_task(hold())
        await entered.wait()
        await _turns()

    async def close(self) -> None:
        assert self._task is not None
        self._leave.set()
        await self._task


def _two_scopes(shared_plan: bool) -> tuple[_OpenScope, _OpenScope]:
    def step() -> LifecycleStep:
        return interpreter_settle_lifecycle_step(switch_interval=timedelta(milliseconds=1))

    if shared_plan:
        # One frozen plan, so both scopes run the same hook objects.
        plan = LifecyclePlan.from_steps(step()).freeze()
        deps = DepsRegistry.from_modules(MockDepsModule()).freeze()
        return (
            _OpenScope(ExecutionRuntime(deps=deps, lifecycle=plan)),
            _OpenScope(ExecutionRuntime(deps=deps, lifecycle=plan)),
        )

    return _OpenScope(_runtime(step())), _OpenScope(_runtime(step()))


@pytest.mark.asyncio
@pytest.mark.parametrize("shared_plan", [False, True], ids=["own steps", "shared plan"])
@pytest.mark.parametrize("first_out", ["first in", "last in"])
async def test_overlapping_scopes_undo_the_settle_only_when_the_last_closes(
    shared_plan: bool, first_out: str
) -> None:
    before = sys.getswitchinterval()
    a, b = _two_scopes(shared_plan)

    await a.open()
    await b.open()

    leaving, staying = (a, b) if first_out == "first in" else (b, a)
    await leaving.close()

    assert gc.get_freeze_count() > 0, "the scope still open lost its frozen heap"
    assert sys.getswitchinterval() == pytest.approx(0.001)

    await staying.close()

    assert gc.get_freeze_count() == 0
    assert sys.getswitchinterval() == before


@pytest.mark.parametrize(
    "kwargs",
    [
        {"switch_interval": timedelta(0)},
        {"switch_interval": timedelta(milliseconds=-1)},
        {"freeze_heap": False},
    ],
)
def test_refuses_a_settle_that_changes_nothing_or_is_invalid(kwargs: dict[str, object]) -> None:
    with pytest.raises(CoreException):
        interpreter_settle_lifecycle_step(**kwargs)  # type: ignore[arg-type]
