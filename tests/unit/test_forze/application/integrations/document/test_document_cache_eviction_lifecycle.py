"""Regression tests for hard-delete eviction against queued fills and shutdown.

Covers the two DocumentCache eviction-lifecycle findings from #1216:

* F1 — a cache miss queued before ``kill``/``kill_many`` must not publish the old
  document after the committed delete evicted it.
* F2 — runtime shutdown must finish (not cancel) an unfinished committed-write
  eviction so surviving/restarted readers cannot get the deleted document.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.document import KeyedUpdate
from forze.application.contracts.execution import Handler, LifecycleStep
from forze.application.execution import runtime as runtime_mod
from forze.application.execution.context import background as background_mod
from forze.application.execution.context.background import BackgroundOwners
from forze.application.execution.lifecycle import LifecyclePlan
from forze.application.execution.operations.registry import OperationRegistry
from forze.application.execution.runtime import ExecutionRuntime
from forze.application.integrations.document import DocumentCache
from forze.application.integrations.document import _command as command_mod
from forze.application.integrations.document import cache as cache_mod
from tests.unit._gateway_codec_helpers import codec_for
from tests.unit.test_forze.application.integrations.document.test_command_orchestration import (
    CommandHarness,
    FakeWriteGateway,
)

# ----------------------- #

_PK = UUID("00000000-0000-0000-0000-0000000000aa")
_OTHER = UUID("00000000-0000-0000-0000-0000000000bb")


class _Doc(BaseModel):
    id: UUID
    rev: int = 1


_DOC_CODEC = codec_for(_Doc)


class _DictCache:
    """Minimal versioned cache backend backed by a dict."""

    def __init__(self) -> None:
        self.entries: dict[str, Any] = {}

    async def get(self, key: str) -> Any:
        return self.entries.get(key)

    async def get_many(self, keys: list[str]) -> tuple[dict[str, Any], list[str]]:
        hits = {k: self.entries[k] for k in keys if k in self.entries}
        misses = [k for k in keys if k not in self.entries]
        return hits, misses

    async def set_versioned(
        self,
        key: str,
        rev: str,
        payload: Any,
        *,
        ttl: Any = None,
    ) -> None:
        self.entries[key] = payload

    async def set_many_versioned(
        self,
        mapping: dict[tuple[str, str], Any],
        *,
        ttl: Any = None,
    ) -> None:
        for (key, _rev), payload in mapping.items():
            self.entries[key] = payload

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        for key in keys:
            self.entries.pop(key, None)


class _RowsWriteGateway(FakeWriteGateway):
    """Write gateway whose hard deletes remove rows from a shared store dict."""

    def __init__(self, store: dict[UUID, _Doc]) -> None:
        super().__init__()
        self.store = store

    async def kill(self, pk: Any) -> None:
        self.calls.append("kill")
        self.store.pop(pk, None)

    async def kill_many(self, pks: Any, *, batch_size: int) -> None:
        self.calls.append("kill_many")
        for pk in pks:
            self.store.pop(pk, None)


class _SlowDeleteCache(_DictCache):
    """Cache whose hard delete takes long enough to outlive the 1s bounded wait."""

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


def _coord(
    cache: Any,
    *,
    after_commit: Callable[[Callable[[], Awaitable[None]]], Awaitable[None]] | None = None,
) -> DocumentCache[_Doc]:
    return DocumentCache(
        read_model_type=_Doc,
        read_codec=_DOC_CODEC,
        document_name="thing",
        cache=cache,
        after_commit=after_commit,
    )


async def _erase(harness: CommandHarness, site: str, pk: UUID) -> None:
    if site == "kill":
        await harness.kill(pk)
    else:
        await harness.kill_many([pk])


def _erase_coro(harness: CommandHarness, site: str, pk: UUID) -> Awaitable[None]:
    return _erase(harness, site, pk)


# ----------------------- #
# F1 — committed hard-delete beats an earlier queued cache fill


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["kill", "kill_many"])
async def test_f1_committed_delete_supersedes_an_earlier_queued_fill(site: str) -> None:
    pk = _PK
    old = _Doc(id=pk, rev=1)
    store: dict[UUID, _Doc] = {pk: old}
    backend = _DictCache()
    deferred: list[Callable[[], Awaitable[None]]] = []

    async def after_commit(fn: Callable[[], Awaitable[None]]) -> None:
        deferred.append(fn)

    coord = _coord(backend, after_commit=after_commit)
    harness = CommandHarness(_RowsWriteGateway(store), coord)

    async def fetch_store() -> Any:
        return store.get(pk)

    # A cache miss before the delete fetches the old document and queues its fill
    # for after the enclosing transaction commits.
    first = await coord.get_read_through(
        pk,
        fetch_on_cache_fault=fetch_store,
        fetch_on_miss_without_lock=fetch_store,
    )
    assert first == old
    assert len(deferred) == 1

    # The delete commits (its write succeeds and its eviction runs).
    await _erase_coro(harness, site, pk)

    # Root commit runs the queued fill.
    for fn in list(deferred):
        await fn()

    # The committed delete must win: no resurrected entry, and a cache-backed read
    # agrees with the store-backed read (both see the document missing).
    assert str(pk) not in backend.entries
    second = await coord.get_read_through(
        pk,
        fetch_on_cache_fault=fetch_store,
        fetch_on_miss_without_lock=fetch_store,
    )
    assert second is None


# ----------------------- #
# F2 — shutdown finishes an unfinished committed-write eviction


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["kill", "kill_many"])
async def test_f2_shutdown_finishes_an_unfinished_committed_write_eviction(
    site: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.01, raising=False)
    pk = _PK
    store: dict[UUID, _Doc] = {pk: _Doc(id=pk, rev=1)}
    backend = _SlowDeleteCache(delay=0.05)
    coord = _coord(backend)
    await coord.set_one(store[pk])
    assert str(pk) in backend.entries

    harness = CommandHarness(_RowsWriteGateway(store), coord)

    # The write succeeds and the command returns while eviction is still running.
    await _erase_coro(harness, site, pk)
    await backend.delete_started.wait()
    assert not backend.delete_finished.is_set()
    assert str(pk) in backend.entries

    # Normal runtime shutdown closes background owners (DocumentCache among them).
    owners = BackgroundOwners()
    owners.register(coord)
    await owners.close(grace=1.0)

    # The eviction finished, so no surviving reader can get the deleted document.
    assert backend.delete_finished.is_set()
    assert str(pk) not in backend.entries


class _GatedDeleteCache(_DictCache):
    """Cache whose hard delete waits for an explicit release, for race control."""

    def __init__(self) -> None:
        super().__init__()
        self.delete_started = asyncio.Event()
        self.delete_release = asyncio.Event()
        self.delete_finished = asyncio.Event()
        self.delete_cancelled = asyncio.Event()

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.delete_started.set()
        try:
            await self.delete_release.wait()
        except asyncio.CancelledError:
            self.delete_cancelled.set()
            raise
        await super().delete_many(keys, hard=hard)
        self.delete_finished.set()


class _Payload:
    """Bare DTO for command tests."""


class _FailingUpdateGateway(FakeWriteGateway):
    async def update(self, pk: Any, dto: Any, *, rev: int) -> tuple[Any, Any]:
        raise RuntimeError("write failed")


# ----------------------- #
# Inline review fixes


@pytest.mark.asyncio
async def test_failed_write_eviction_is_not_awaited_at_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed write must not leave its invalidation tracked as a committed eviction."""

    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.01, raising=False)
    backend = _SlowDeleteCache(delay=0.2)
    coord = _coord(backend)
    harness = CommandHarness(_FailingUpdateGateway(), coord)

    with pytest.raises(RuntimeError, match="write failed"):
        await harness.update(_PK, 1, _Payload(), return_new=False)

    await backend.delete_started.wait()
    assert not backend.delete_finished.is_set()

    owners = BackgroundOwners()
    owners.register(coord)
    await owners.close(grace=1.0)

    assert backend.delete_cancelled.is_set()
    assert not backend.delete_finished.is_set()


@pytest.mark.asyncio
async def test_a_fill_queued_during_delete_is_superseded_after_the_await() -> None:
    """A fill queued while hard-delete awaits the backend is still superseded."""

    pk = _PK
    old = _Doc(id=pk, rev=1)
    backend = _GatedDeleteCache()
    deferred: list[Callable[[], Awaitable[None]]] = []

    async def after_commit(fn: Callable[[], Awaitable[None]]) -> None:
        deferred.append(fn)

    coord = _coord(backend, after_commit=after_commit)
    fetch_started = asyncio.Event()
    fetch_release = asyncio.Event()

    async def fetch_store() -> _Doc:
        fetch_started.set()
        await fetch_release.wait()
        return old

    read_task = asyncio.create_task(
        coord.get_read_through(
            pk,
            fetch_on_cache_fault=fetch_store,
            fetch_on_miss_without_lock=fetch_store,
        )
    )
    await fetch_started.wait()

    clear_task = asyncio.create_task(coord.invalidate_keys_now(pk))
    await backend.delete_started.wait()

    fetch_release.set()
    assert await read_task == old
    assert len(deferred) == 1

    backend.delete_release.set()
    await clear_task

    for fn in list(deferred):
        await fn()

    assert str(pk) not in backend.entries


@pytest.mark.asyncio
async def test_update_many_then_kill_keeps_the_undelleted_key_refresh() -> None:
    """A bulk fill drops only the deleted key, keeping its sibling's refresh."""

    backend = _DictCache()
    deferred: list[Callable[[], Awaitable[None]]] = []

    async def after_commit(fn: Callable[[], Awaitable[None]]) -> None:
        deferred.append(fn)

    coord = _coord(backend, after_commit=after_commit)
    harness = CommandHarness(FakeWriteGateway(), coord)

    async def _to_read_many(domains: Any, *, pks: Any = None) -> list[_Doc]:
        return [_Doc(id=d.id, rev=d.rev) for d in domains]

    harness._to_read_many = _to_read_many  # type: ignore[method-assign]

    await harness.update_many(
        [
            KeyedUpdate(id=_PK, rev=1, dto=_Payload()),
            KeyedUpdate(id=_OTHER, rev=1, dto=_Payload()),
        ],
        return_new=True,
    )
    await harness.kill(_PK)

    for fn in list(deferred):
        await fn()

    assert str(_PK) not in backend.entries
    assert str(_OTHER) in backend.entries


class _GatedWriteGateway(FakeWriteGateway):
    """Write gateway that holds a write in flight until released."""

    def __init__(self) -> None:
        super().__init__()
        self.write_started = asyncio.Event()
        self.write_release = asyncio.Event()

    async def update(self, pk: Any, dto: Any, *, rev: int) -> tuple[Any, Any]:
        self.write_started.set()
        await self.write_release.wait()
        return await super().update(pk, dto, rev=rev)


# ----------------------- #
# Round-3 inline review fixes


@pytest.mark.asyncio
async def test_inflight_write_eviction_is_awaited_at_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shutdown must see an eviction whose write is still in flight, not miss it."""

    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.005, raising=False)
    backend = _SlowDeleteCache(delay=0.05)
    coord = _coord(backend)
    write_gw = _GatedWriteGateway()
    harness = CommandHarness(write_gw, coord)

    write_task = asyncio.create_task(harness.update(_PK, 1, _Payload(), return_new=False))
    await write_gw.write_started.wait()
    await backend.delete_started.wait()

    owners = BackgroundOwners()
    owners.register(coord)

    try:
        await owners.close(grace=1.0)
        finished_at_close = backend.delete_finished.is_set()
    finally:
        write_gw.write_release.set()
        await asyncio.gather(write_task, return_exceptions=True)
        if not backend.delete_finished.is_set():
            await backend.delete_finished.wait()

    assert finished_at_close


@pytest.mark.asyncio
async def test_a_pre_delete_fetch_completing_after_delete_is_superseded() -> None:
    """A miss fetched before a delete that completes after the delete is still superseded."""

    pk = _PK
    old = _Doc(id=pk, rev=1)
    backend = _GatedDeleteCache()
    deferred: list[Callable[[], Awaitable[None]]] = []

    async def after_commit(fn: Callable[[], Awaitable[None]]) -> None:
        deferred.append(fn)

    coord = _coord(backend, after_commit=after_commit)
    fetch_started = asyncio.Event()
    fetch_release = asyncio.Event()

    async def fetch_store() -> _Doc:
        fetch_started.set()
        await fetch_release.wait()
        return old

    read_task = asyncio.create_task(
        coord.get_read_through(
            pk,
            fetch_on_cache_fault=fetch_store,
            fetch_on_miss_without_lock=fetch_store,
        )
    )
    await fetch_started.wait()

    clear_task = asyncio.create_task(coord.invalidate_keys_now(pk))
    await backend.delete_started.wait()
    backend.delete_release.set()
    await clear_task

    fetch_release.set()
    assert await read_task == old
    assert len(deferred) == 1

    for fn in list(deferred):
        await fn()

    assert str(pk) not in backend.entries


# ----------------------- #
# #1221 F2 — eviction drain ordered before backing-client teardown


class _TeardownSensitiveDeleteCache(_DictCache):
    """Hard delete is lost if client teardown runs before the eviction finishes."""

    def __init__(self, *, delay: float, order: list[str]) -> None:
        super().__init__()
        self._delay = delay
        self._order = order
        self.closed = False
        self.delete_started = asyncio.Event()
        self.delete_finished = asyncio.Event()
        self.settled = asyncio.Event()
        self.delete_lost = False

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.delete_started.set()
        try:
            await asyncio.sleep(self._delay)
            if self.closed:
                self.delete_lost = True
                self._order.append("eviction_lost")
                raise RuntimeError("backing client closed before eviction finished")
            await super().delete_many(keys, hard=hard)
            self.delete_finished.set()
            self._order.append("eviction_done")
        finally:
            self.settled.set()


class _WedgedDeleteCache(_DictCache):
    """Hard delete that never completes on its own."""

    def __init__(self) -> None:
        super().__init__()
        self.delete_started = asyncio.Event()
        self.delete_cancelled = asyncio.Event()

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.delete_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.delete_cancelled.set()
            raise


@pytest.mark.asyncio
async def test_eviction_finishes_before_teardown_when_shutdown_grace_expires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Grace expiry cancels aclose, but the ordered eviction drain still finishes the
    committed delete before lifecycle teardown closes its backing client."""

    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    order: list[str] = []
    backend = _TeardownSensitiveDeleteCache(delay=0.15, order=order)
    pk = _PK
    store: dict[UUID, _Doc] = {pk: _Doc(id=pk, rev=1)}
    coord = _coord(backend)
    await coord.set_one(store[pk])

    async def _teardown(_ctx: Any) -> None:
        backend.closed = True
        order.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=0.1),
    )
    harness = CommandHarness(_RowsWriteGateway(store), coord)

    async with runtime.scope():
        runtime.get_context().background_owners.register(coord)
        await harness.kill(pk)
        await backend.delete_started.wait()
        assert not backend.delete_finished.is_set()

    # Give an orphaned eviction a moment to settle so its loss is observable, not a
    # task leaked past the loop.
    await asyncio.wait_for(backend.settled.wait(), timeout=0.5)

    assert order == ["eviction_done", "teardown"]
    assert not backend.delete_lost
    assert str(pk) not in backend.entries


@pytest.mark.asyncio
async def test_eviction_drain_after_grace_is_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged eviction stalls shutdown no longer than grace plus the bounded extra drain."""

    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    backend = _WedgedDeleteCache()
    pk = _PK
    store: dict[UUID, _Doc] = {pk: _Doc(id=pk, rev=1)}
    coord = _coord(backend)
    await coord.set_one(store[pk])

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client")).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=0.05),
    )
    harness = CommandHarness(_RowsWriteGateway(store), coord)

    loop = asyncio.get_running_loop()
    started_at = 0.0
    async with runtime.scope():
        runtime.get_context().background_owners.register(coord)
        await harness.kill(pk)
        await backend.delete_started.wait()
        started_at = loop.time()

    elapsed = loop.time() - started_at

    assert elapsed < 1.0
    await asyncio.wait_for(backend.delete_cancelled.wait(), timeout=0.5)


# ----------------------- #
# #1221 bot round 2 — drain bound hygiene


class _CancelCleanupDeleteCache(_DictCache):
    """Hard delete that takes async cleanup work to unwind after cancellation."""

    def __init__(self, *, cleanup: float, order: list[str]) -> None:
        super().__init__()
        self._cleanup = cleanup
        self._order = order
        self.delete_started = asyncio.Event()
        self.unwound = asyncio.Event()

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.delete_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.sleep(self._cleanup)
            self._order.append("eviction_unwound")
            self.unwound.set()
            raise


@pytest.mark.asyncio
async def test_cancelled_leftover_eviction_is_awaited_before_close_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """At the drain bound, cancellation is awaited to unwind before teardown proceeds."""

    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    order: list[str] = []
    backend = _CancelCleanupDeleteCache(cleanup=0.01, order=order)
    pk = _PK
    store: dict[UUID, _Doc] = {pk: _Doc(id=pk, rev=1)}
    coord = _coord(backend)
    await coord.set_one(store[pk])

    harness = CommandHarness(_RowsWriteGateway(store), coord)
    await harness.kill(pk)
    await backend.delete_started.wait()

    owners = BackgroundOwners()
    owners.register(coord)
    await owners.close(grace=0.02, eviction_drain_timeout=0.05)

    awaited_at_close = backend.unwound.is_set()
    if not awaited_at_close:
        await asyncio.wait_for(backend.unwound.wait(), timeout=0.5)

    assert awaited_at_close
    assert order == ["eviction_unwound"]


class _HangingDrainer:
    """Owner whose drain call ignores its timeout entirely."""

    def __init__(self) -> None:
        self.drain_cancelled = asyncio.Event()

    async def aclose(self) -> None:
        pass

    async def drain_evictions(self, *, timeout: float) -> bool:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.drain_cancelled.set()
            raise


@pytest.mark.asyncio
async def test_eviction_drain_has_an_outer_deadline_against_a_hanging_drainer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drainer that ignores its own timeout cannot stall background-owner close."""

    monkeypatch.setattr(background_mod, "EVICTION_DRAIN_CANCEL_GRACE_SECONDS", 0.02, raising=False)
    owners = BackgroundOwners()
    hanging = _HangingDrainer()
    owners.register(hanging)

    loop = asyncio.get_running_loop()
    started_at = loop.time()
    closed = await asyncio.wait_for(
        owners.close(grace=0.01, eviction_drain_timeout=0.05), timeout=0.5
    )
    elapsed = loop.time() - started_at

    assert closed == 1
    assert elapsed < 0.5
    await asyncio.wait_for(hanging.drain_cancelled.wait(), timeout=0.2)


@pytest.mark.asyncio
async def test_cancellation_during_background_close_still_runs_lifecycle_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancellation during background-owner close (incl. eviction drain) still tears down."""

    monkeypatch.setattr(background_mod, "EVICTION_DRAIN_CANCEL_GRACE_SECONDS", 0.02, raising=False)
    order: list[str] = []

    async def _teardown(_ctx: Any) -> None:
        order.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=0.05),
    )

    class _DrainOwner:
        def __init__(self) -> None:
            self.drain_started = asyncio.Event()

        async def aclose(self) -> None:
            pass

        async def drain_evictions(self, *, timeout: float) -> bool:
            self.drain_started.set()
            await asyncio.Event().wait()
            return True

    owner = _DrainOwner()

    async def _run_scope() -> None:
        async with runtime.scope():
            runtime.get_context().background_owners.register(owner)

    task = asyncio.create_task(_run_scope())
    await owner.drain_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert order == ["teardown"]


@pytest.mark.asyncio
async def test_cancellation_during_drain_still_cancels_in_flight_operations_before_teardown() -> (
    None
):
    """A cancelled drain still cancels in-flight operations before clients tear down."""

    order: list[str] = []

    @attrs.define(slots=True, kw_only=True, frozen=True)
    class _StuckHandler(Handler[str, str]):
        started: asyncio.Event
        cancelled: asyncio.Event

        async def __call__(self, args: str) -> str:
            self.started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                order.append("op_cancelled")
                self.cancelled.set()
                raise
            return args

    async def _teardown(_ctx: Any) -> None:
        order.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(seconds=10.0),
        shutdown_step_timeout=timedelta(seconds=0.5),
    )
    handler = _StuckHandler(started=asyncio.Event(), cancelled=asyncio.Event())
    registry = OperationRegistry(handlers={"op": lambda _ctx: handler}).freeze()
    op_task: asyncio.Task[Any] | None = None
    cancel_task: asyncio.Task[Any] | None = None

    async def _run_scope() -> None:
        nonlocal op_task, cancel_task
        main = asyncio.current_task()
        assert main is not None

        async with runtime.scope():
            ctx = runtime.get_context()
            op_task = asyncio.create_task(registry.resolve("op", ctx)("x"))
            await handler.started.wait()

            async def _cancel_mid_drain() -> None:
                while not ctx.drain_gate.draining:  # noqa: ASYNC110
                    await asyncio.sleep(0)
                await asyncio.sleep(0.02)
                main.cancel()

            cancel_task = asyncio.create_task(_cancel_mid_drain())

    with pytest.raises(asyncio.CancelledError):
        await _run_scope()

    observed = list(order)
    for task in (op_task, cancel_task):
        if task is not None and not task.done():
            task.cancel()
    await asyncio.gather(
        *(task for task in (op_task, cancel_task) if task is not None),
        return_exceptions=True,
    )

    assert observed == ["op_cancelled", "teardown"]


@pytest.mark.asyncio
async def test_cancellation_during_background_close_still_finishes_eviction_before_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled background-owner close keeps its bounded drain alive before teardown."""

    monkeypatch.setattr(command_mod, "_INVALIDATE_WAIT_SECONDS", 0.001, raising=False)
    order: list[str] = []
    backend = _TeardownSensitiveDeleteCache(delay=0.15, order=order)
    pk = _PK
    store: dict[UUID, _Doc] = {pk: _Doc(id=pk, rev=1)}
    coord = _coord(backend)
    await coord.set_one(store[pk])

    close_started = asyncio.Event()

    class _MarkerOwner:
        async def aclose(self) -> None:
            close_started.set()
            await asyncio.Event().wait()

    async def _teardown(_ctx: Any) -> None:
        backend.closed = True
        order.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=0.1),
    )
    harness = CommandHarness(_RowsWriteGateway(store), coord)
    marker = _MarkerOwner()
    cancel_task: asyncio.Task[Any] | None = None

    async def _run_scope() -> None:
        nonlocal cancel_task
        main = asyncio.current_task()
        assert main is not None
        async with runtime.scope():
            ctx = runtime.get_context()
            ctx.background_owners.register(coord)
            ctx.background_owners.register(marker)
            await harness.kill(pk)
            await backend.delete_started.wait()

            async def _cancel_mid_close() -> None:
                await close_started.wait()
                main.cancel()

            cancel_task = asyncio.create_task(_cancel_mid_close())

    with pytest.raises(asyncio.CancelledError):
        await _run_scope()

    if cancel_task is not None and not cancel_task.done():
        cancel_task.cancel()
    await asyncio.gather(
        *(task for task in (cancel_task,) if task is not None),
        return_exceptions=True,
    )
    await asyncio.wait_for(backend.settled.wait(), timeout=0.5)

    assert order == ["eviction_done", "teardown"]
    assert not backend.delete_lost
    assert str(pk) not in backend.entries


# ----------------------- #
# Coverage of drain_evictions branches


@pytest.mark.asyncio
async def test_drain_evictions_returns_true_when_nothing_is_pending() -> None:
    coord = _coord(_DictCache())

    assert await coord.drain_evictions(timeout=1.0) is True


@pytest.mark.asyncio
async def test_drain_evictions_cancels_a_pending_eviction_on_non_positive_timeout() -> None:
    coord = _coord(_DictCache())
    eviction = asyncio.create_task(asyncio.Event().wait())
    coord.track_eviction(eviction)

    assert await coord.drain_evictions(timeout=0.0) is False
    assert eviction.cancelled()


# ----------------------- #
# Coverage of shutdown cancellation during cancel_in_flight and drainable stop


@attrs.define(slots=True, kw_only=True, frozen=True)
class _StubbornHandler(Handler[str, str]):
    started: asyncio.Event
    cancel_seen: asyncio.Event
    release: asyncio.Event

    async def __call__(self, args: str) -> str:
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancel_seen.set()
            await self.release.wait()
            raise
        return args


@pytest.mark.asyncio
async def test_cancellation_during_cancel_in_flight_logs_and_still_tears_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mock_logger = MagicMock()
    monkeypatch.setattr(runtime_mod, "logger", mock_logger)
    order: list[str] = []

    async def _teardown(_ctx: Any) -> None:
        order.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=1.0),
    )
    handler = _StubbornHandler(
        started=asyncio.Event(),
        cancel_seen=asyncio.Event(),
        release=asyncio.Event(),
    )
    registry = OperationRegistry(handlers={"op": lambda _ctx: handler}).freeze()
    op_task: asyncio.Task[Any] | None = None
    cancel_task: asyncio.Task[Any] | None = None

    async def _run_scope() -> None:
        nonlocal op_task, cancel_task
        main = asyncio.current_task()
        assert main is not None

        async with runtime.scope():
            ctx = runtime.get_context()
            op_task = asyncio.create_task(registry.resolve("op", ctx)("x"))
            await handler.started.wait()

            async def _cancel_in_cancel_in_flight() -> None:
                await handler.cancel_seen.wait()
                main.cancel()

            cancel_task = asyncio.create_task(_cancel_in_cancel_in_flight())

    with pytest.raises(asyncio.CancelledError):
        await _run_scope()

    assert order == ["teardown"]
    warnings = [str(call.args[0]) for call in mock_logger.warning.call_args_list]
    assert any(
        "Shutdown interrupted while cancelling in-flight operations" in warning
        for warning in warnings
    )

    handler.release.set()
    for task in (op_task, cancel_task):
        if task is not None and not task.done():
            task.cancel()
    await asyncio.gather(
        *(task for task in (op_task, cancel_task) if task is not None),
        return_exceptions=True,
    )


@pytest.mark.asyncio
async def test_cancellation_during_drainables_stop_logs_and_still_tears_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mock_logger = MagicMock()
    monkeypatch.setattr(runtime_mod, "logger", mock_logger)
    order: list[str] = []

    class _BlockingLoop:
        def __init__(self) -> None:
            self.stop_started = asyncio.Event()
            self.cancelled = asyncio.Event()

        @property
        def loop_name(self) -> str:
            return "blocking-loop"

        async def stop(self, *, deadline: float) -> bool:
            self.stop_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled.set()
                raise
            return True

    async def _teardown(_ctx: Any) -> None:
        order.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=1.0),
    )
    loop = _BlockingLoop()
    cancel_task: asyncio.Task[Any] | None = None

    async def _run_scope_cancelling() -> None:
        nonlocal cancel_task
        main = asyncio.current_task()
        assert main is not None

        async with runtime.scope():
            ctx = runtime.get_context()
            ctx.drainables.register(loop)

            async def _cancel_in_stop_all() -> None:
                await loop.stop_started.wait()
                main.cancel()

            cancel_task = asyncio.create_task(_cancel_in_stop_all())

    with pytest.raises(asyncio.CancelledError):
        await _run_scope_cancelling()

    assert order == ["teardown"]
    warnings = [str(call.args[0]) for call in mock_logger.warning.call_args_list]
    assert any(
        "Shutdown interrupted while stopping background loops" in warning for warning in warnings
    )
    await asyncio.wait_for(loop.cancelled.wait(), timeout=0.5)
    if cancel_task is not None and not cancel_task.done():
        cancel_task.cancel()
    if cancel_task is not None:
        await asyncio.gather(cancel_task, return_exceptions=True)


# ----------------------- #
# Bot round 6 — bounded cleanup/unwind before teardown


@attrs.define(slots=True, kw_only=True, frozen=True)
class _UnwindingHandler(Handler[str, str]):
    started: asyncio.Event
    cancel_seen: asyncio.Event

    async def __call__(self, args: str) -> str:
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancel_seen.set()
            await asyncio.sleep(0.05)
            ORDER.append("op_unwound")
            raise
        return args


ORDER: list[str] = []


@pytest.mark.asyncio
async def test_cancellation_during_cancel_in_flight_awaits_op_unwind_before_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ORDER.clear()
    mock_logger = MagicMock()
    monkeypatch.setattr(runtime_mod, "logger", mock_logger)

    async def _teardown(_ctx: Any) -> None:
        ORDER.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=1.0),
    )
    handler = _UnwindingHandler(started=asyncio.Event(), cancel_seen=asyncio.Event())
    registry = OperationRegistry(handlers={"op": lambda _ctx: handler}).freeze()
    op_task: asyncio.Task[Any] | None = None
    cancel_task: asyncio.Task[Any] | None = None

    async def _run_scope() -> None:
        nonlocal op_task, cancel_task
        main = asyncio.current_task()
        assert main is not None

        async with runtime.scope():
            ctx = runtime.get_context()
            op_task = asyncio.create_task(registry.resolve("op", ctx)("x"))
            await handler.started.wait()

            async def _cancel_in_cancel_in_flight() -> None:
                await handler.cancel_seen.wait()
                main.cancel()

            cancel_task = asyncio.create_task(_cancel_in_cancel_in_flight())

    with pytest.raises(asyncio.CancelledError):
        await _run_scope()

    observed = list(ORDER)
    for task in (op_task, cancel_task):
        if task is not None and not task.done():
            task.cancel()
    await asyncio.gather(
        *(task for task in (op_task, cancel_task) if task is not None),
        return_exceptions=True,
    )

    assert observed == ["op_unwound", "teardown"]


@pytest.mark.asyncio
async def test_cancellation_during_drainables_stop_awaits_loop_stop_before_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ORDER.clear()
    mock_logger = MagicMock()
    monkeypatch.setattr(runtime_mod, "logger", mock_logger)

    class _FinishingLoop:
        def __init__(self) -> None:
            self.stop_started = asyncio.Event()

        @property
        def loop_name(self) -> str:
            return "finishing-loop"

        async def stop(self, *, deadline: float) -> bool:
            self.stop_started.set()
            await asyncio.sleep(0.05)
            ORDER.append("loop_stopped")
            return True

    async def _teardown(_ctx: Any) -> None:
        ORDER.append("teardown")

    plan = LifecyclePlan.from_steps(LifecycleStep(id="client", shutdown=_teardown)).freeze()
    runtime = ExecutionRuntime(
        lifecycle=plan,
        drain_timeout=timedelta(0),
        shutdown_step_timeout=timedelta(seconds=1.0),
    )
    loop = _FinishingLoop()
    cancel_task: asyncio.Task[Any] | None = None

    async def _run_scope() -> None:
        nonlocal cancel_task
        main = asyncio.current_task()
        assert main is not None

        async with runtime.scope():
            ctx = runtime.get_context()
            ctx.drainables.register(loop)

            async def _cancel_in_stop_all() -> None:
                await loop.stop_started.wait()
                main.cancel()

            cancel_task = asyncio.create_task(_cancel_in_stop_all())

    with pytest.raises(asyncio.CancelledError):
        await _run_scope()

    observed = list(ORDER)
    if cancel_task is not None and not cancel_task.done():
        cancel_task.cancel()
    if cancel_task is not None:
        await asyncio.gather(cancel_task, return_exceptions=True)

    assert observed == ["loop_stopped", "teardown"]


class _CancelSuppressingDeleteCache(_DictCache):
    """Hard delete swallows cancellation until the test releases it."""

    def __init__(self) -> None:
        super().__init__()
        self.delete_started = asyncio.Event()
        self.cancel_seen = asyncio.Event()
        self.release = asyncio.Event()
        self.task: asyncio.Task[Any] | None = None

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        self.task = asyncio.current_task()
        self.delete_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancel_seen.set()
            await self.release.wait()


@pytest.mark.asyncio
async def test_drain_evictions_bounds_the_cancel_unwind_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cache_mod, "EVICTION_CANCEL_UNWIND_SECONDS", 0.02, raising=False)
    mock_logger = MagicMock()
    monkeypatch.setattr(cache_mod, "logger", mock_logger)
    backend = _CancelSuppressingDeleteCache()
    coord = _coord(backend)
    harness = CommandHarness(_RowsWriteGateway({}), coord)
    await harness.kill(_PK)
    await backend.delete_started.wait()
    started_at = asyncio.get_running_loop().time()
    outcome: Any = None
    try:
        outcome = await asyncio.wait_for(coord.drain_evictions(timeout=0.05), timeout=0.5)
    finally:
        backend.release.set()
        if backend.task is not None:
            await asyncio.gather(backend.task, return_exceptions=True)
    elapsed = asyncio.get_running_loop().time() - started_at

    assert outcome is False
    assert elapsed < 0.5
    errors = [str(call.args[0]) for call in mock_logger.error.call_args_list]
    assert any("did not unwind after cancellation" in message for message in errors)
