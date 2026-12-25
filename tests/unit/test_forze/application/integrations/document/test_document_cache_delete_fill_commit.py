"""PoCs for #1259: a hard delete must win over fills from both race windows.

Window 1: a fill already started (blocked in ``set_versioned``) when the delete
commits writes the old document after the eviction.
Window 2: a reader starts after the delete eviction but before the write commits
(also across a transaction commit boundary), sees the old row and fills it.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable, Sequence
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel

from forze.application.integrations.document import DocumentCache
from tests.unit._gateway_codec_helpers import codec_for
from tests.unit.test_forze.application.integrations.document.test_command_orchestration import (
    CommandHarness,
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


_COORD_DOC_CODEC = codec_for(_Doc)


class _BlockingSetCache(_DictCache):
    """Cache whose versioned write blocks so a fill can be held mid-write."""

    def __init__(self) -> None:
        super().__init__()
        self.set_started = asyncio.Event()
        self.set_release = asyncio.Event()

    async def set_versioned(
        self,
        key: str,
        rev: str,
        payload: Any,
        *,
        ttl: Any = None,
    ) -> None:
        self.set_started.set()
        await self.set_release.wait()
        await super().set_versioned(key, rev, payload, ttl=ttl)


class _SignallingDeleteCache(_DictCache):
    """Cache that signals when the hard-delete eviction has finished."""

    def __init__(self) -> None:
        super().__init__()
        self.delete_finished = asyncio.Event()

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        await super().delete_many(keys, hard=hard)
        self.delete_finished.set()


class _HeldWriteGateway(_RowsWriteGateway):
    """Write gateway that holds the delete before committing it to the store."""

    def __init__(self, store: dict[UUID, _Doc]) -> None:
        super().__init__(store)
        self.write_started = asyncio.Event()
        self.write_release = asyncio.Event()

    async def kill(self, pk: Any) -> None:
        self.calls.append("kill")
        self.write_started.set()
        await self.write_release.wait()
        self.store.pop(pk, None)

    async def kill_many(self, pks: Any, *, batch_size: int) -> None:
        self.calls.append("kill_many")
        self.write_started.set()
        await self.write_release.wait()
        for pk in pks:
            self.store.pop(pk, None)


class _RecordingWriteGateway(_RowsWriteGateway):
    """Write gateway whose delete commits only when the test applies the tx commit."""

    def __init__(self, store: dict[UUID, _Doc]) -> None:
        super().__init__(store)
        self.pending: list[UUID] = []

    async def kill(self, pk: Any) -> None:
        self.calls.append("kill")
        self.pending.append(pk)

    async def kill_many(self, pks: Any, *, batch_size: int) -> None:
        self.calls.append("kill_many")
        self.pending.extend(pks)

    def commit(self) -> None:
        for pk in self.pending:
            self.store.pop(pk, None)
        self.pending.clear()


async def _erase(harness: CommandHarness, site: str, pk: UUID) -> None:
    if site == "kill":
        await harness.kill(pk)
    else:
        await harness.kill_many([pk])


def _coord_for(backend: Any, **kwargs: Any) -> DocumentCache[_Doc]:
    return DocumentCache(
        read_model_type=_Doc,
        read_codec=_COORD_DOC_CODEC,
        document_name="thing",
        cache=backend,
        **kwargs,
    )


# ----------------------- #
# Window 1: fill already started when the hard delete commits


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["kill", "kill_many"])
async def test_window_1_started_fill_cannot_resurrect_deleted_doc(site: str) -> None:
    pk = _PK
    old = _Doc(id=pk, rev=1)
    store: dict[UUID, _Doc] = {pk: old}
    backend = _BlockingSetCache()
    coord = _coord_for(backend)
    harness = CommandHarness(_RowsWriteGateway(store), coord)

    async def fetch() -> _Doc | None:
        return store.get(pk)

    read_task = asyncio.create_task(
        coord.get_read_through(
            pk,
            fetch_on_cache_fault=fetch,
            fetch_on_miss_without_lock=fetch,
        )
    )
    await backend.set_started.wait()
    assert str(pk) not in backend.entries

    # The fill is mid-write; the delete commits and evicts.
    await _erase(harness, site, pk)
    assert pk not in store

    backend.set_release.set()
    assert await read_task == old

    # The fill that started before the delete must not leave the old document cached.
    assert str(pk) not in backend.entries


# ----------------------- #
# Window 2: read starts after the eviction and before the delete commits


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["kill", "kill_many"])
async def test_window_2_read_after_eviction_before_commit_cannot_resurrect(site: str) -> None:
    pk = _PK
    old = _Doc(id=pk, rev=1)
    store: dict[UUID, _Doc] = {pk: old}
    backend = _SignallingDeleteCache()
    coord = _coord_for(backend)
    gateway = _HeldWriteGateway(store)
    harness = CommandHarness(gateway, coord)

    kill_task = asyncio.create_task(_erase(harness, site, pk))
    await gateway.write_started.wait()
    await backend.delete_finished.wait()
    assert str(pk) not in backend.entries
    assert pk in store

    async def fetch() -> _Doc | None:
        return store.get(pk)

    # The delete has not committed yet, so the reader still sees the old row and fills it.
    assert (
        await coord.get_read_through(
            pk,
            fetch_on_cache_fault=fetch,
            fetch_on_miss_without_lock=fetch,
        )
        == old
    )
    assert str(pk) in backend.entries

    gateway.write_release.set()
    await kill_task

    # The committed delete must win over the fill queued/started in the window.
    assert str(pk) not in backend.entries


@pytest.mark.asyncio
async def test_window_2_transaction_commit_drops_fill_queued_before_commit() -> None:
    """Inside a transaction, the delete's win must last until the transaction commits."""

    pk = _PK
    old = _Doc(id=pk, rev=1)
    store: dict[UUID, _Doc] = {pk: old}
    backend = _DictCache()
    deferred: list[Callable[[], Awaitable[None]]] = []

    async def after_commit(fn: Callable[[], Awaitable[None]]) -> None:
        deferred.append(fn)

    coord = _coord_for(backend, after_commit=after_commit)
    gateway = _RecordingWriteGateway(store)
    harness = CommandHarness(gateway, coord)

    await harness.kill(pk)
    assert str(pk) not in backend.entries

    async def fetch() -> _Doc | None:
        return store.get(pk)

    # Transaction is still open: the reader sees the old row and queues its fill.
    assert (
        await coord.get_read_through(
            pk,
            fetch_on_cache_fault=fetch,
            fetch_on_miss_without_lock=fetch,
        )
        == old
    )
    assert str(pk) not in backend.entries

    # Commit applies the delete and runs the post-commit callbacks.
    gateway.commit()
    for fn in list(deferred):
        await fn()

    assert str(pk) not in backend.entries


# ----------------------- #
# Property-style ordering sweep


class _JitterCache(_DictCache):
    def __init__(self, rng: random.Random) -> None:
        super().__init__()
        self._rng = rng

    async def _jitter(self) -> None:
        for _ in range(self._rng.randint(0, 3)):
            await asyncio.sleep(0)

    async def get(self, key: str) -> Any:
        await self._jitter()
        return await super().get(key)

    async def set_versioned(
        self,
        key: str,
        rev: str,
        payload: Any,
        *,
        ttl: Any = None,
    ) -> None:
        await self._jitter()
        await super().set_versioned(key, rev, payload, ttl=ttl)

    async def set_many_versioned(
        self,
        mapping: dict[tuple[str, str], Any],
        *,
        ttl: Any = None,
    ) -> None:
        await self._jitter()
        await super().set_many_versioned(mapping, ttl=ttl)

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        await self._jitter()
        await super().delete_many(keys, hard=hard)


class _JitterWriteGateway(_RowsWriteGateway):
    def __init__(self, store: dict[UUID, _Doc], rng: random.Random) -> None:
        super().__init__(store)
        self._rng = rng

    async def _jitter(self) -> None:
        for _ in range(self._rng.randint(0, 3)):
            await asyncio.sleep(0)

    async def kill(self, pk: Any) -> None:
        self.calls.append("kill")
        await self._jitter()
        self.store.pop(pk, None)

    async def kill_many(self, pks: Any, *, batch_size: int) -> None:
        self.calls.append("kill_many")
        await self._jitter()
        for pk in pks:
            self.store.pop(pk, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", range(24))
async def test_property_delete_fill_order_never_leaves_deleted_doc(seed: int) -> None:
    rng = random.Random(seed)
    pk = _PK
    old = _Doc(id=pk, rev=1)
    store: dict[UUID, _Doc] = {pk: old}
    backend = _JitterCache(rng)
    coord = _coord_for(backend)
    harness = CommandHarness(_JitterWriteGateway(store, rng), coord)

    async def fetch() -> _Doc | None:
        await asyncio.sleep(0)
        doc = store.get(pk)
        if doc is None:
            raise LookupError("deleted")
        return doc

    async def reader() -> Any:
        try:
            return await coord.get_read_through(
                pk,
                fetch_on_cache_fault=fetch,
                fetch_on_miss_without_lock=fetch,
            )
        except LookupError:
            return None

    async def deleter() -> None:
        if rng.random() < 0.5:
            await asyncio.sleep(0)
        await harness.kill(pk)

    await asyncio.gather(reader(), deleter())
    # Settle any committed-write evictions before checking the final cache state.
    await coord.drain_evictions(timeout=1.0)
    assert str(pk) not in backend.entries
