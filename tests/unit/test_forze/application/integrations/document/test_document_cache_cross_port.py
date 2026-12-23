"""Cross-port queued-fill supersession for document specs with two coordinators.

Every backend factory with separate query and command ports builds two
``DocumentCache`` coordinators for one spec. A committed delete through the command
port must mark fills queued by the query port superseded (#1221 F1), while a fill with
no subsequent delete still lands.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

from forze.application.contracts.cache import CacheDepKey, CacheSpec
from forze.application.contracts.document import DocumentSpec
from forze.application.execution import Deps, ExecutionContext
from forze.application.execution.context.background import BackgroundOwners
from forze.application.execution.context.transaction import TransactionContext
from forze.application.integrations.document import DocumentCache
from forze.application.integrations.document.cache import shared_fill_registry
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from tests.support.execution_context import context_from_deps
from tests.unit._gateway_codec_helpers import codec_for

# ----------------------- #

_PK = UUID("00000000-0000-0000-0000-0000000000aa")
_OTHER = UUID("00000000-0000-0000-0000-0000000000bb")
_NOW = datetime(2026, 1, 1, tzinfo=UTC)


class _Read(ReadDocument):
    title: str


class _Domain(Document):
    title: str


class _Create(CreateDocumentCmd):
    title: str


class _Update(BaseDTO):
    title: str | None = None


def _spec() -> DocumentSpec:
    return DocumentSpec(
        name="cross_port_docs",
        read=_Read,
        write={"domain": _Domain, "create_cmd": _Create, "update_cmd": _Update},
        cache=CacheSpec(name="cross_port_docs"),
    )


def _doc(pk: UUID, *, rev: int = 1) -> _Read:
    return _Read(
        id=pk,
        rev=rev,
        created_at=_NOW,
        last_update_at=_NOW,
        title="thing",
    )


class _DictCache:
    """Minimal versioned cache backend shared by both coordinators."""

    def __init__(self) -> None:
        self.entries: dict[str, Any] = {}
        self.evictions: list[list[str]] = []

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
        self.evictions.append(list(keys))
        for key in keys:
            self.entries.pop(key, None)


def _ctx(backend: _DictCache, extra: dict[Any, Any]) -> ExecutionContext:
    return context_from_deps(
        Deps.plain(
            {
                **extra,
                CacheDepKey: lambda _ctx, _spec: backend,
            }
        )
    )


async def _exercise_cross_port(
    monkeypatch: pytest.MonkeyPatch,
    ctx: ExecutionContext,
    spec: DocumentSpec,
    backend: _DictCache,
    build: Callable[[ExecutionContext, DocumentSpec], tuple[Any, Any]],
) -> None:
    deferred: list[Callable[[], Awaitable[None]]] = []

    async def _defer(_self: Any, cb: Any, *, fatal: bool = False) -> None:
        deferred.append(cb)

    monkeypatch.setattr(TransactionContext, "run_or_defer", _defer)

    query_cache, command_cache = build(ctx, spec)
    assert query_cache is not command_cache

    async def fetch(pk: UUID) -> _Read:
        return _doc(pk)

    # A query-port miss queues its post-commit fill.
    first = await query_cache.get_read_through(
        _PK,
        fetch_on_cache_fault=lambda: fetch(_PK),
        fetch_on_miss_without_lock=lambda: fetch(_PK),
    )
    assert first == _doc(_PK)
    assert len(deferred) == 1

    # The command port commits a hard delete (its eviction calls this entry point).
    await command_cache.invalidate_keys_now(_PK)

    # Commit runs every queued fill callback.
    for cb in list(deferred):
        await cb()
    deferred.clear()

    # The deleted document is never republished by the query-port fill.
    assert str(_PK) not in backend.entries

    # A fill with no subsequent delete still runs.
    second = await query_cache.get_read_through(
        _OTHER,
        fetch_on_cache_fault=lambda: fetch(_OTHER),
        fetch_on_miss_without_lock=lambda: fetch(_OTHER),
    )
    assert second == _doc(_OTHER)
    assert len(deferred) == 1
    for cb in list(deferred):
        await cb()
    assert str(_OTHER) in backend.entries


# ----------------------- #


@pytest.mark.asyncio
async def test_postgres_query_port_fill_is_superseded_by_command_port_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("forze_postgres")
    from unittest.mock import MagicMock

    from forze_postgres.execution.deps import (
        ConfigurablePostgresDocument,
        ConfigurablePostgresReadOnlyDocument,
    )
    from forze_postgres.execution.deps.configs import (
        PostgresDocumentConfig,
        PostgresReadOnlyDocumentConfig,
    )
    from forze_postgres.execution.deps.keys import (
        PostgresClientDepKey,
        PostgresIntrospectorDepKey,
    )

    backend = _DictCache()
    ctx = _ctx(
        backend,
        {
            PostgresClientDepKey: MagicMock(),
            PostgresIntrospectorDepKey: MagicMock(),
        },
    )

    def build(c: ExecutionContext, spec: DocumentSpec) -> tuple[Any, Any]:
        query = ConfigurablePostgresReadOnlyDocument(
            config=PostgresReadOnlyDocumentConfig(read=("public", "v_docs")),
        )(c, spec)
        command = ConfigurablePostgresDocument(
            config=PostgresDocumentConfig(
                read=("public", "t"),
                write=("public", "t"),
                bookkeeping_strategy="application",
            ),
        )(c, spec)
        return query.document_cache, command.document_cache

    await _exercise_cross_port(monkeypatch, ctx, _spec(), backend, build)


@pytest.mark.asyncio
async def test_mongo_query_port_fill_is_superseded_by_command_port_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("forze_mongo")
    from unittest.mock import MagicMock

    from forze_mongo.execution.deps import (
        ConfigurableMongoDocument,
        ConfigurableMongoReadOnlyDocument,
    )
    from forze_mongo.execution.deps.configs import (
        MongoDocumentConfig,
        MongoReadOnlyDocumentConfig,
    )
    from forze_mongo.execution.deps.keys import MongoClientDepKey
    from forze_mongo.kernel.client import MongoClient

    backend = _DictCache()
    ctx = _ctx(backend, {MongoClientDepKey: MagicMock(spec=MongoClient)})

    def build(c: ExecutionContext, spec: DocumentSpec) -> tuple[Any, Any]:
        query = ConfigurableMongoReadOnlyDocument(
            config=MongoReadOnlyDocumentConfig(read=("db", "c")),
        )(c, spec)
        command = ConfigurableMongoDocument(
            config=MongoDocumentConfig(read=("db", "c"), write=("db", "c")),
        )(c, spec)
        return query.document_cache, command.document_cache

    await _exercise_cross_port(monkeypatch, ctx, _spec(), backend, build)


@pytest.mark.asyncio
async def test_firestore_query_port_fill_is_superseded_by_command_port_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("forze_firestore")

    from forze_firestore.execution.deps import (
        ConfigurableFirestoreDocument,
        ConfigurableFirestoreReadOnlyDocument,
    )
    from forze_firestore.execution.deps.configs import (
        FirestoreDocumentConfig,
        FirestoreReadOnlyDocumentConfig,
    )
    from forze_firestore.execution.deps.keys import FirestoreClientDepKey

    backend = _DictCache()
    ctx = _ctx(backend, {FirestoreClientDepKey: object()})

    def build(c: ExecutionContext, spec: DocumentSpec) -> tuple[Any, Any]:
        query = ConfigurableFirestoreReadOnlyDocument(
            config=FirestoreReadOnlyDocumentConfig(read=("(default)", "coll")),
        )(c, spec)
        command = ConfigurableFirestoreDocument(
            config=FirestoreDocumentConfig(
                read=("(default)", "r"),
                write=("(default)", "w"),
            ),
        )(c, spec)
        return query.document_cache, command.document_cache

    await _exercise_cross_port(monkeypatch, ctx, _spec(), backend, build)


# ----------------------- #
# #1221 bot round 2 — tenant-scoped queued-fill keys


@pytest.mark.asyncio
async def test_cross_tenant_delete_does_not_suppress_another_tenants_same_pk_fill() -> None:
    backend = _DictCache()
    owners = BackgroundOwners()
    registry = shared_fill_registry(owners, "thing")
    tenant = ["t-b"]
    deferred: list[Callable[[], Awaitable[None]]] = []

    async def _defer(cb: Callable[[], Awaitable[None]]) -> None:
        deferred.append(cb)

    def make_coord() -> DocumentCache[_Read]:
        return DocumentCache(
            read_model_type=_Read,
            read_codec=codec_for(_Read),
            document_name="thing",
            cache=backend,
            after_commit=_defer,
            tenant_key=lambda: tenant[0],
            fill_registry=registry,
        )

    query = make_coord()
    command = make_coord()
    fills: list[list[int]] = []

    async def fill_for(pk: UUID) -> Callable[[list[int]], Awaitable[None]]:
        async def _fill(kept: list[int]) -> None:
            fills.append(kept)
            backend.entries[str(pk)] = b"filled"

        return _fill

    # Tenant B queues a fill for pk.
    await query.defer_fill([_PK], await fill_for(_PK))

    # Tenant A deletes the same pk. Tenant B's fill must still run.
    tenant[0] = "t-a"
    await command.clear(_PK)
    for cb in list(deferred):
        await cb()
    assert fills == [[0]]
    assert str(_PK) in backend.entries

    # Same-tenant delete still suppresses the fill (shipped #1217 semantics).
    fills.clear()
    deferred.clear()
    backend.entries.clear()
    tenant[0] = "t-b"
    await query.defer_fill([_OTHER], await fill_for(_OTHER))
    await command.clear(_OTHER)
    for cb in list(deferred):
        await cb()
    assert fills == []
    assert str(_OTHER) not in backend.entries
