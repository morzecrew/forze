"""PoCs for #1260: shutdown/eviction gaps around the DocumentCache drain."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel

from forze.application.contracts.cache import CacheInvalidation, CacheSpec, L1Spec
from forze.application.contracts.execution import LifecycleStep
from forze.application.execution.context.background import BackgroundOwners
from forze.application.execution.lifecycle import LifecyclePlan
from forze.application.execution.runtime import ExecutionRuntime
from forze.application.integrations.document import DocumentCache
from forze.application.integrations.document import _command as command_mod
from forze.application.integrations.document import cache as cache_mod
from tests.unit._gateway_codec_helpers import codec_for
from tests.unit.test_forze.application.integrations.document.test_command_orchestration import (
    CommandHarness,
    FakeWriteGateway,
)
from tests.unit.test_forze.application.integrations.document.test_document_cache_eviction_lifecycle import (
    _DictCache,
    _RowsWriteGateway,
)

# ----------------------- #

_PK = UUID("00000000-0000-0000-0000-0000000000aa")


class _Doc(BaseModel):
    id: UUID
    rev: int = 1


_DOC_CODEC = codec_for(_Doc)


class _SlowPushCache(_DictCache):
    """Slow hard delete plus invalidation-push subscription tracking."""

    def __init__(self, *, delay: float) -> None:
        super().__init__()
        self._delay = delay
        self.subscriptions = 0
        self.callback: Callable[[CacheInvalidation], None] | None = None
        self.unsubscribed = asyncio.Event()
        self.delete_started = asyncio.Event()
        self.delete_finished = asyncio.Event()
        self.delete_cancelled = asyncio.Event()

    async def subscribe_invalidations(
        self,
        callback: Callable[[CacheInvalidation], None],
        *,
        live_within: timedelta | None = None,
    ) -> Callable[[], Awaitable[None]]:
        self.subscriptions += 1
        self.callback = callback

        async def _unsubscribe() -> None:
            self.callback = None
            self.unsubscribed.set()

        return _unsubscribe

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.delete_started.set()
        try:
            await asyncio.sleep(self._delay)
        except asyncio.CancelledError:
            self.delete_cancelled.set()
            raise
        await super().delete_many(keys, hard=hard)
        self.delete_finished.set()


class _SlowDeleteCache(_DictCache):
    """Hard delete slow enough to outlive a small grace/timeout."""

    def __init__(self, *, delay: float) -> None:
        super().__init__()
        self._delay = delay
        self.delete_started = asyncio.Event()
        self.delete_finished = asyncio.Event()
        self.delete_cancelled = asyncio.Event()

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.delete_started.set()
        try:
            await asyncio.sleep(self._delay)
        except asyncio.CancelledError:
            self.delete_cancelled.set()
            raise
        await super().delete_many(keys, hard=hard)
        self.delete_finished.set()


class _HeldKillGateway(FakeWriteGateway):
    """Kill whose write stays in flight until cancelled."""

    def __init__(self) -> None:
        super().__init__()
        self.write_started = asyncio.Event()

    async def kill(self, pk: Any) -> None:
        self.calls.append("kill")
        self.write_started.set()
        await asyncio.Event().wait()


class _HungUnsubscribeDeleteCache(_DictCache):
    """Subscription unsubscribe hangs, and a pending hard delete unwinds by clearing keys."""

    def __init__(self) -> None:
        super().__init__()
        self.callback: Callable[[CacheInvalidation], None] | None = None
        self.unsubscribe_release = asyncio.Event()
        self.unsubscribe_finished = asyncio.Event()
        self.delete_started = asyncio.Event()
        self.delete_cancelled = asyncio.Event()
        self.delete_task: asyncio.Task[Any] | None = None

    async def subscribe_invalidations(
        self,
        callback: Callable[[CacheInvalidation], None],
        *,
        live_within: timedelta | None = None,
    ) -> Callable[[], Awaitable[None]]:
        self.callback = callback

        async def _unsubscribe() -> None:
            await self.unsubscribe_release.wait()
            self.callback = None
            self.unsubscribe_finished.set()

        return _unsubscribe

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.delete_task = asyncio.current_task()
        self.delete_started.set()

        try:
            await asyncio.Event().wait()

        except asyncio.CancelledError:
            self.delete_cancelled.set()
            await super().delete_many(keys, hard=hard)
            raise


def _coord(backend: Any, *, l1: bool = False) -> DocumentCache[_Doc]:
    return DocumentCache(
        read_model_type=_Doc,
        read_codec=_DOC_CODEC,
        document_name="thing",
        cache=backend,
        after_commit=None,
        cache_spec=(
            CacheSpec(
                name="c",
                ttl=timedelta(seconds=300),
                l1=L1Spec(ttl=timedelta(seconds=60)),
            )
            if l1
            else None
        ),
        tenant_key=(lambda: None) if l1 else None,
    )


# ----------------------- #
# 1. Invalidation-push subscription released after a long eviction


@pytest.mark.asyncio
async def test_subscription_released_when_eviction_outlasts_shutdown_grace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    pk = _PK
    old = _Doc(id=pk, rev=1)
    backend = _SlowPushCache(delay=0.12)
    coord = _coord(backend, l1=True)
    store: dict[UUID, _Doc] = {pk: old}
    harness = CommandHarness(_RowsWriteGateway(store), coord)

    async def fetch() -> _Doc:
        return old

    # A first read subscribes to invalidation push and warms the cache.
    assert (
        await coord.get_read_through(
            pk,
            fetch_on_cache_fault=fetch,
            fetch_on_miss_without_lock=fetch,
        )
        == old
    )
    assert backend.subscriptions == 1
    assert str(pk) in backend.entries

    await harness.kill(pk)
    await backend.delete_started.wait()

    owners = BackgroundOwners()
    owners.register(coord)
    try:
        await owners.close(grace=0.01, eviction_drain_timeout=0.2)
        released_at_close = backend.unsubscribed.is_set()
    finally:
        if not backend.delete_finished.is_set():
            await asyncio.wait_for(backend.delete_finished.wait(), timeout=1.0)

    assert released_at_close
    assert str(pk) not in backend.entries


@pytest.mark.asyncio
async def test_subscription_release_failure_does_not_break_close() -> None:
    coord = _coord(_DictCache())

    async def _failing_unsubscribe() -> None:
        raise RuntimeError("unsubscribe failed")

    coord._l1_push["unsubscribe"] = _failing_unsubscribe  # pyright: ignore[reportPrivateUsage]

    await coord.aclose()

    assert "unsubscribe" not in coord._l1_push  # pyright: ignore[reportPrivateUsage]
    assert "release_task" not in coord._l1_push  # pyright: ignore[reportPrivateUsage]


@pytest.mark.asyncio
async def test_subscription_release_cancelled_then_retried_completes() -> None:
    coord = _coord(_DictCache())
    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def _slow_unsubscribe() -> None:
        started.set()
        await release.wait()
        finished.set()

    coord._l1_push["unsubscribe"] = _slow_unsubscribe  # pyright: ignore[reportPrivateUsage]

    first = asyncio.create_task(coord.aclose())
    await started.wait()
    first.cancel()

    with pytest.raises(asyncio.CancelledError):
        await first

    assert not finished.is_set()

    release.set()
    await coord.aclose()

    assert finished.is_set()
    assert "unsubscribe" not in coord._l1_push  # pyright: ignore[reportPrivateUsage]
    assert "release_task" not in coord._l1_push  # pyright: ignore[reportPrivateUsage]


# ----------------------- #
# 2. A zero timeout still drains (cancels and unwinds) pending evictions


@pytest.mark.asyncio
async def test_zero_eviction_drain_timeout_still_cancels_pending_eviction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    pk = _PK
    old = _Doc(id=pk, rev=1)
    backend = _SlowDeleteCache(delay=0.08)
    coord = _coord(backend)
    store: dict[UUID, _Doc] = {pk: old}
    harness = CommandHarness(_RowsWriteGateway(store), coord)
    await coord.set_one(old)

    await harness.kill(pk)
    await backend.delete_started.wait()

    owners = BackgroundOwners()
    owners.register(coord)
    try:
        await owners.close(grace=0.01, eviction_drain_timeout=0.0)
        cancelled_at_close = backend.delete_cancelled.is_set()
        finished_at_close = backend.delete_finished.is_set()
    finally:
        if not backend.delete_cancelled.is_set() and not backend.delete_finished.is_set():
            await asyncio.wait_for(backend.delete_finished.wait(), timeout=1.0)

    assert cancelled_at_close
    assert not finished_at_close


@pytest.mark.asyncio
async def test_runtime_zero_shutdown_step_timeout_cancels_pending_eviction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    pk = _PK
    old = _Doc(id=pk, rev=1)
    backend = _SlowDeleteCache(delay=0.08)
    coord = _coord(backend)
    store: dict[UUID, _Doc] = {pk: old}
    harness = CommandHarness(_RowsWriteGateway(store), coord)
    await coord.set_one(old)

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client")).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(0),
    )

    try:
        async with runtime.scope():
            runtime.get_context().background_owners.register(coord)
            await harness.kill(pk)
            await backend.delete_started.wait()

        cancelled_at_exit = backend.delete_cancelled.is_set()
    finally:
        if not backend.delete_cancelled.is_set() and not backend.delete_finished.is_set():
            await asyncio.wait_for(backend.delete_finished.wait(), timeout=1.0)

    assert cancelled_at_exit


# ----------------------- #
# 3. Eviction of a cancelled write is drained like a committed one


@pytest.mark.asyncio
async def test_cancelled_write_eviction_is_awaited_at_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    pk = _PK
    old = _Doc(id=pk, rev=1)
    backend = _SlowDeleteCache(delay=0.05)
    coord = _coord(backend)
    gateway = _HeldKillGateway()
    harness = CommandHarness(gateway, coord)
    await coord.set_one(old)
    assert str(pk) in backend.entries

    kill_task = asyncio.create_task(harness.kill(pk))
    await gateway.write_started.wait()
    await backend.delete_started.wait()
    kill_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await kill_task

    owners = BackgroundOwners()
    owners.register(coord)
    await owners.close(grace=1.0)

    assert backend.delete_finished.is_set()
    assert str(pk) not in backend.entries


# ----------------------- #
# 4. A slow/hung subscription release cannot skip the eviction cancel/unwind path


@pytest.mark.asyncio
async def test_hung_unsubscribe_does_not_skip_zero_timeout_eviction_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    monkeypatch.setattr(cache_mod, "EVICTION_CANCEL_UNWIND_SECONDS", 0.02, raising=False)
    pk = _PK
    old = _Doc(id=pk, rev=1)
    backend = _HungUnsubscribeDeleteCache()
    coord = _coord(backend, l1=True)
    store: dict[UUID, _Doc] = {pk: old}
    harness = CommandHarness(_RowsWriteGateway(store), coord)

    async def fetch() -> _Doc:
        return old

    assert (
        await coord.get_read_through(
            pk,
            fetch_on_cache_fault=fetch,
            fetch_on_miss_without_lock=fetch,
        )
        == old
    )
    assert str(pk) in backend.entries
    assert "unsubscribe" in coord._l1_push  # pyright: ignore[reportPrivateUsage]

    await harness.kill(pk)
    await backend.delete_started.wait()
    assert str(pk) in backend.entries

    owners = BackgroundOwners()
    owners.register(coord)
    try:
        await asyncio.wait_for(
            owners.close(grace=0.01, eviction_drain_timeout=0.0),
            timeout=1.5,
        )
        cancelled_at_close = backend.delete_cancelled.is_set()
        done_at_close = backend.delete_task is not None and backend.delete_task.done()
        readable_at_close = str(pk) in backend.entries
    finally:
        backend.unsubscribe_release.set()

        if backend.delete_task is not None and not backend.delete_task.done():
            backend.delete_task.cancel()

        await asyncio.gather(
            *(task for task in (backend.delete_task,) if task is not None),
            return_exceptions=True,
        )
        await asyncio.wait_for(backend.unsubscribe_finished.wait(), timeout=1.0)
        await coord.aclose()

    assert cancelled_at_close
    assert done_at_close
    assert not readable_at_close


@pytest.mark.asyncio
async def test_aclose_bounds_a_hung_unsubscribe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cache_mod, "EVICTION_CANCEL_UNWIND_SECONDS", 0.02, raising=False)
    coord = _coord(_DictCache(), l1=True)
    gate = asyncio.Event()
    finished = asyncio.Event()

    async def _slow_unsubscribe() -> None:
        await gate.wait()
        finished.set()

    coord._l1_push["unsubscribe"] = _slow_unsubscribe  # pyright: ignore[reportPrivateUsage]

    await asyncio.wait_for(coord.aclose(), timeout=0.5)

    assert not finished.is_set()
    assert "release_task" in coord._l1_push  # pyright: ignore[reportPrivateUsage]

    gate.set()
    await asyncio.wait_for(finished.wait(), timeout=1.0)
    await coord.aclose()

    assert "unsubscribe" not in coord._l1_push  # pyright: ignore[reportPrivateUsage]
    assert "release_task" not in coord._l1_push  # pyright: ignore[reportPrivateUsage]
