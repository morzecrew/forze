"""Background-owner registry: closes registered owners, isolates failures, bounded."""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest

from forze.application.execution.context import background as background_mod
from forze.application.execution.context.background import BackgroundOwners

# ----------------------- #


class _Owner:
    def __init__(self, *, fail: bool = False, hang: bool = False) -> None:
        self.fail = fail
        self.hang = hang
        self.closed = False

    async def aclose(self) -> None:
        if self.hang:
            await asyncio.Event().wait()  # never returns on its own

        self.closed = True

        if self.fail:
            raise RuntimeError("aclose boom")


class TestBackgroundOwners:
    async def test_close_is_a_noop_when_empty(self) -> None:
        assert await BackgroundOwners().close(grace=1.0) == 0

    async def test_close_calls_aclose_on_each_owner(self) -> None:
        reg = BackgroundOwners()
        a, b = _Owner(), _Owner()
        reg.register(a)
        reg.register(b)

        assert await reg.close(grace=1.0) == 2
        assert a.closed and b.closed

    async def test_close_isolates_owner_failures(self) -> None:
        reg = BackgroundOwners()
        boom, ok = _Owner(fail=True), _Owner()
        reg.register(boom)
        reg.register(ok)

        # A failing aclose neither blocks the other owner nor raises out of close.
        assert await reg.close(grace=1.0) == 2
        assert ok.closed

    async def test_close_is_bounded_by_grace(self) -> None:
        reg = BackgroundOwners()
        hung = _Owner(hang=True)  # keep a strong ref so the weak registry retains it
        reg.register(hung)

        # A wedged aclose does not hang shutdown — close returns once the grace elapses.
        assert await reg.close(grace=0.01) == 1

    async def test_registry_holds_owners_weakly(self) -> None:
        import gc
        import weakref

        reg = BackgroundOwners()
        owner = _Owner()
        ref = weakref.ref(owner)
        reg.register(owner)

        del owner
        gc.collect()

        # A collected owner (no live background work keeping it alive) drops out silently.
        assert ref() is None
        assert await reg.close(grace=1.0) == 0


# ----------------------- #


@pytest.mark.asyncio
async def test_a_failing_eviction_drainer_is_logged_and_close_still_completes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = RuntimeError("drain boom")

    class _FailingDrainer:
        closed = False

        async def aclose(self) -> None:
            self.closed = True

        async def drain_evictions(self, *, timeout: float) -> bool:
            raise error

    mock_logger = MagicMock()
    monkeypatch.setattr(background_mod, "logger", mock_logger)
    reg = BackgroundOwners()
    owner = _FailingDrainer()
    reg.register(owner)

    assert await reg.close(grace=1.0, eviction_drain_timeout=0.1) == 1
    assert owner.closed

    calls = mock_logger.error.call_args_list
    assert any(
        "failed to drain evictions at shutdown" in str(call.args[0])
        and call.kwargs.get("exc_info") is error
        for call in calls
    )


@pytest.mark.asyncio
async def test_outer_deadline_still_bounds_a_drainer_swallowing_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drainer ignoring CancelledError cannot hold background-owner close open."""

    monkeypatch.setattr(background_mod, "EVICTION_DRAIN_CANCEL_GRACE_SECONDS", 0.02, raising=False)
    release = asyncio.Event()
    swallowed = asyncio.Event()

    class _SwallowingDrainer:
        async def aclose(self) -> None:
            pass

        async def drain_evictions(self, *, timeout: float) -> bool:
            task = asyncio.current_task()
            assert task is not None
            self.task = task
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                swallowed.set()
                await release.wait()
                return True

    owner = _SwallowingDrainer()
    reg = BackgroundOwners()
    reg.register(owner)

    loop = asyncio.get_running_loop()
    started_at = loop.time()
    closed = await asyncio.wait_for(reg.close(grace=0.01, eviction_drain_timeout=0.05), timeout=0.5)
    elapsed = loop.time() - started_at

    assert closed == 1
    assert elapsed < 0.5
    await asyncio.wait_for(swallowed.wait(), timeout=0.2)

    release.set()
    await asyncio.wait_for(owner.task, timeout=0.5)
