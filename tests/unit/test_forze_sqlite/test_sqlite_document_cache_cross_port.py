"""Cross-port queued-fill supersession for the SQLite document store (#1258).

The query and command dep keys bind the same factory but resolve to separate adapters, each
with its own ``DocumentCache``. They must share one per-spec queued-fill registry, so a hard
delete through one port supersedes a cache fill queued by the other.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from forze.application.contracts.cache import CacheDepKey, CacheSpec
from forze.application.contracts.deps import backend_of
from forze.application.contracts.document import DocumentSpec
from forze.application.execution import Deps
from forze.base.exceptions import CoreException, ExceptionKind
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from tests.support.sqlite_store import TX, sqlite_store

# ----------------------- #


class _Read(ReadDocument):
    login: str


class _Domain(Document):
    login: str


class _Create(CreateDocumentCmd):
    login: str


class _Update(BaseDTO):
    login: str | None = None


def _spec() -> DocumentSpec[Any, Any, Any, Any]:
    return DocumentSpec(
        name="cached_things",
        read=_Read,
        write={"domain": _Domain, "create_cmd": _Create, "update_cmd": _Update},
        cache=CacheSpec(name="cached_things_cache"),
    )


class _DictCache:
    """Minimal versioned cache backend, mirroring the cross-port backend tests."""

    def __init__(self) -> None:
        self.entries: dict[str, Any] = {}

    async def get(self, key: str) -> Any:
        return self.entries.get(key)

    async def get_many(self, keys: Sequence[str]) -> tuple[dict[str, Any], list[str]]:
        hits = {k: self.entries[k] for k in keys if k in self.entries}
        misses = [k for k in keys if k not in self.entries]
        return hits, misses

    async def set_versioned(self, key: str, rev: str, payload: Any, *, ttl: Any = None) -> None:
        self.entries[key] = payload

    async def set_many_versioned(
        self, mapping: Mapping[tuple[str, str], Any], *, ttl: Any = None
    ) -> None:
        for (key, _rev), payload in mapping.items():
            self.entries[key] = payload

    async def delete_many(self, keys: Sequence[str], *, hard: bool) -> None:
        for key in keys:
            self.entries.pop(key, None)


def _store(tmp_path: Path) -> tuple[Any, _DictCache, DocumentSpec[Any, Any, Any, Any]]:
    backend = _DictCache()
    spec = _spec()
    store = sqlite_store(
        tmp_path,
        documents=[str(spec.name)],
        extra=Deps.plain({CacheDepKey: lambda _ctx, _spec: backend}),
    )
    return store, backend, spec


async def test_command_port_delete_drops_the_query_ports_queued_fill(tmp_path: Path) -> None:
    store, backend, spec = _store(tmp_path)

    try:
        query = store.ctx.document.query(spec)
        command = store.ctx.document.command(spec)
        created = await command.create(_Create(login="a"))

        # Cold cache after the create warmed it.
        backend.entries.clear()

        async with store.ctx.tx_ctx.scope(TX):
            row = await query.get(created.id)
            assert row.id == created.id

            await command.kill(created.id)

        # The committed delete wins over the fill queued by the query port.
        assert str(created.id) not in backend.entries

        with pytest.raises(CoreException) as missing:
            await query.get(created.id)

        assert missing.value.kind is ExceptionKind.NOT_FOUND
    finally:
        await store.close()


async def test_query_port_delete_drops_the_command_ports_queued_fill(tmp_path: Path) -> None:
    store, backend, spec = _store(tmp_path)

    try:
        query = backend_of(store.ctx.document.query(spec))
        command = backend_of(store.ctx.document.command(spec))
        created = await command.create(_Create(login="a"))

        backend.entries.clear()

        async with store.ctx.tx_ctx.scope(TX):
            row = await command.get(created.id)
            assert row.id == created.id

            await query.kill(created.id)

        assert str(created.id) not in backend.entries
    finally:
        await store.close()


async def test_a_delete_drops_only_its_own_queued_fill(tmp_path: Path) -> None:
    store, backend, spec = _store(tmp_path)

    try:
        query = store.ctx.document.query(spec)
        command = store.ctx.document.command(spec)
        doomed = await command.create(_Create(login="a"))
        kept = await command.create(_Create(login="b"))

        backend.entries.clear()

        async with store.ctx.tx_ctx.scope(TX):
            await query.get(doomed.id)
            await query.get(kept.id)
            await command.kill(doomed.id)

        assert str(doomed.id) not in backend.entries
        assert str(kept.id) in backend.entries
    finally:
        await store.close()
