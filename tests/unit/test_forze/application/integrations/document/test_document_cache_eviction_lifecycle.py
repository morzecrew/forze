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
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel

from forze.application.contracts.document import KeyedUpdate
from forze.application.execution.context.background import BackgroundOwners
from forze.application.integrations.document import DocumentCache
from forze.application.integrations.document import _command as command_mod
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
