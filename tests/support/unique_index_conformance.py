"""Conformance battery for unique ``required_indexes`` entries.

A unique entry is not a storage guarantee, so nothing refuses a store that cannot keep one. A
store that can keeps it the way a unique index does, and they must agree on how, or a test
that passes on the mock fails on the store it stands in for:

1. **a duplicate is refused** with ``conflict`` (code ``core.conflict``) on every write that
   can produce one: ``create``, ``create_many`` (against a stored row and within the batch),
   ``ensure``, ``update``, ``update_many``, ``upsert`` (either arm) and ``update_matching``;
2. **a row is not a duplicate of itself**: an update that keeps its key, or changes another
   field, is allowed, and a key a row moves off is free again;
3. **a null counts as one value** unless the entry sets ``skip_null``, which exempts it;
4. **a soft-deleted row keeps its key**: no store's index is partial on deletion;
5. **uniqueness holds per tenant** on a tenant-aware route.

Stored state after a refused batch is not compared: Postgres and SQLite refuse the whole
batch, while the mock and Mongo keep the rows written before the refused one.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager
from typing import Any
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.document import (
    DocumentIndex,
    DocumentSpec,
    DocumentWriteTypes,
    KeyedUpdate,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import ExecutionContext, InvocationMetadata
from forze.base.exceptions import CoreException, ExceptionKind
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze_kits.domain.soft_deletion import SoftDeletionMixin

# ----------------------- #


class UniqueDoc(SoftDeletionMixin, Document):
    login: str
    code: str | None = None
    tag: str | None = None
    note: str = ""


class UniqueRead(ReadDocument):
    login: str
    code: str | None = None
    tag: str | None = None
    note: str = ""
    is_deleted: bool = False


class UniqueCreate(CreateDocumentCmd):
    login: str
    code: str | None = None
    tag: str | None = None
    note: str = ""


class UniqueUpdate(BaseDTO):
    login: str | None = None
    code: str | None = None
    tag: str | None = None
    note: str | None = None
    is_deleted: bool | None = None


UNIQUE_INDEX_SPEC = DocumentSpec[UniqueRead, UniqueDoc, UniqueCreate, UniqueUpdate](
    name="unique_indexed",
    read=UniqueRead,
    write=DocumentWriteTypes(domain=UniqueDoc, create_cmd=UniqueCreate, update_cmd=UniqueUpdate),
    required_indexes=(
        DocumentIndex(fields=("login",), unique=True),
        # Nullable: a null counts as one value.
        DocumentIndex(fields=("code",), unique=True),
        # Nullable and exempt: any number of rows hold no tag.
        DocumentIndex(fields=("tag",), unique=True, skip_null=True),
        DocumentIndex(fields=("note",)),
    ),
)
"""Three unique entries, one per null reading, and a plain one that refuses nothing."""


def make(login: str, **fields: Any) -> UniqueCreate:
    """A create for *login*, whose ``code`` is the login unless *fields* says otherwise."""

    return UniqueCreate(**{"login": login, "code": login, **fields})


async def refused(call: Awaitable[Any]) -> None:
    """Await *call* and require the refusal every store raises for a unique violation."""

    with pytest.raises(CoreException) as caught:
        await call

    assert (caught.value.kind, caught.value.code) == (ExceptionKind.CONFLICT, "core.conflict")


# ....................... #


async def assert_unique_indexes(command: Any, query: Any, *, update_matching: bool) -> None:
    """Run claims 1–4 against one empty store. *update_matching* is off for a store that does
    not run it."""

    a = await command.create(make("a"))

    # 1. Every write path that can produce a duplicate refuses it.
    await refused(command.create(make("a", code="a-other")))
    await refused(command.create(make("a-other", code="a")))
    await refused(command.create_many([make("m1"), make("a")]))
    await refused(command.create_many([make("m2"), make("m2")]))
    await refused(command.ensure(uuid4(), make("a")))

    b = await command.create(make("b"))
    await refused(command.update(b.id, b.rev, UniqueUpdate(login="a")))
    await refused(command.update(b.id, b.rev, UniqueUpdate(code="a")))
    await refused(command.update_many([KeyedUpdate(id=b.id, rev=b.rev, dto=UniqueUpdate(login="a"))]))
    await refused(command.upsert(uuid4(), make("a"), UniqueUpdate()))
    await refused(command.upsert(b.id, make("unused"), UniqueUpdate(login="a")))

    if update_matching:
        await refused(command.update_matching({"$values": {"id": b.id}}, UniqueUpdate(login="a")))

    # 2. A row is not its own duplicate, and a key it moves off is free.
    b = await command.update(b.id, b.rev, UniqueUpdate(login="b", note="same key"))
    b = await command.update(b.id, b.rev, UniqueUpdate(login="b2", code="b2"))
    await command.create(make("b"))
    await command.upsert(a.id, make("unused"), UniqueUpdate(note="upserted onto itself"))

    # 3. A null counts as one value; `skip_null` exempts it; a plain entry refuses nothing.
    await command.create(make("null-1", code=None))
    await refused(command.create(make("null-2", code=None)))
    await command.create(make("tag-1", tag="t"))
    await refused(command.create(make("tag-2", tag="t")))
    await command.create(make("untagged", note="same note"))
    await command.create(make("untagged-too", note="same note"))

    # 4. A soft-deleted row keeps its key.
    gone = await command.create(make("deleted"))
    await command.update(gone.id, gone.rev, UniqueUpdate(is_deleted=True))
    await refused(command.create(make("deleted")))

    # Read back: whatever a store kept of a refused batch, no key is held twice.
    rows = (await query.find_many()).hits

    for field in ("login", "code", "tag"):
        held = [getattr(row, field) for row in rows if getattr(row, field) is not None]
        assert len(held) == len(set(held)), (field, sorted(held))

    assert {row.login for row in rows} >= {
        "a",
        "b",
        "b2",
        "null-1",
        "tag-1",
        "untagged",
        "untagged-too",
        "deleted",
    }


# ....................... #


def tenant_binder(ctx: ExecutionContext) -> Callable[[UUID], AbstractContextManager[Any]]:
    """Binds *ctx* to a tenant, for :func:`assert_unique_per_tenant`."""

    def bind(tenant: UUID) -> AbstractContextManager[Any]:
        return ctx.inv_ctx.bind(
            metadata=InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4()),
            authn=AuthnIdentity(principal_id=uuid4()),
            tenant=TenantIdentity(tenant_id=tenant),
        )

    return bind


async def assert_unique_per_tenant(ctx: ExecutionContext) -> None:
    """Claim 5, on a tenant-aware route of :data:`UNIQUE_INDEX_SPEC`."""

    bind = tenant_binder(ctx)

    with bind(uuid4()):
        await ctx.document.command(UNIQUE_INDEX_SPEC).create(make("shared"))

    with bind(uuid4()):
        command = ctx.document.command(UNIQUE_INDEX_SPEC)
        await command.create(make("shared"))
        await refused(command.create(make("shared")))
