"""The Mongo leg of the migration battery: sweep accounting and verify over real documents."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

pytest.importorskip("pymongo")

from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentQueryDepKey,
)
from forze.application.execution import Deps, ExecutionContext
from forze.application.integrations.crypto import reencrypt_documents
from forze_mongo.execution.deps.configs import MongoDocumentConfig
from forze_mongo.execution.deps.factories import ConfigurableMongoDocument
from forze_mongo.execution.deps.keys import MongoClientDepKey
from forze_mongo.kernel.client import MongoClient
from tests.support.crypto_migration_conformance import (
    DOCUMENT_MIGRATION_BATTERY,
    DocumentCheck,
    DocumentMigrationHarness,
    PersonCreate,
    PersonUpdate,
    crypto_deps,
    spec,
    to_update,
)
from tests.support.execution_context import context_from_deps

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


def _ctx(
    mongo_client: MongoClient, db: str, collection: str, *, history: str | None = None
) -> ExecutionContext:
    configurable = ConfigurableMongoDocument(
        config=MongoDocumentConfig(
            read=(db, collection),
            write=(db, collection),
            history=None if history is None else (db, history),
        )
    )

    return context_from_deps(
        Deps.merge(
            crypto_deps(),
            Deps.plain(
                {
                    MongoClientDepKey: mongo_client,
                    DocumentQueryDepKey: configurable,
                    DocumentCommandDepKey: configurable,
                }
            ),
        )
    )


@pytest_asyncio.fixture
async def harness(mongo_client: MongoClient) -> DocumentMigrationHarness:
    database = await mongo_client.db()
    ctx = _ctx(mongo_client, database.name, f"migration_people_{uuid4().hex[:8]}")

    return DocumentMigrationHarness(
        query=ctx.document.query(spec()),
        command=ctx.document.command(spec()),
        plain_query=ctx.document.query(spec(encrypted=False)),
        plain_command=ctx.document.command(spec(encrypted=False)),
        backend="mongo",
    )


@pytest.mark.parametrize("check", DOCUMENT_MIGRATION_BATTERY, ids=lambda check: check.__name__)
async def test_document_migration_battery(
    check: DocumentCheck, harness: DocumentMigrationHarness
) -> None:
    await check(harness)


async def test_a_read_back_write_is_never_merged_onto_a_newer_revision(
    mongo_client: MongoClient,
) -> None:
    database = await mongo_client.db()
    suffix = uuid4().hex[:8]
    ctx = _ctx(
        mongo_client,
        database.name,
        f"migration_people_{suffix}",
        history=f"migration_people_h_{suffix}",
    )
    query = ctx.document.query(spec(history=True))
    command = ctx.document.command(spec(history=True))
    raw = ctx.document.query(spec(encrypted=False, history=True))
    created = await command.create(PersonCreate(name="n", secret="s"))
    sealed = (await raw.get(created.id)).secret
    raced = False

    class _Racing:
        """Changes the sealed field between the sweep's read and its write."""

        async def update(self, pk: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal raced

            if not raced:
                raced = True
                await command.update(pk, created.rev, PersonUpdate(secret="app"))

            return await command.update(pk, *args, **kwargs)

    report = await reencrypt_documents(
        query,
        _Racing(),  # type: ignore[arg-type]
        to_update=to_update,
        read_back=True,
        max_conflict_retries=1,
    )

    # Merged onto the app's revision, the write would seal the app's value, and the read-back
    # would report it as a change. Refused instead, the row is read again and rewritten.
    assert (report.rewritten, report.superseded) == (1, 0)
    assert (await query.get(created.id)).secret == "app"
    assert (await raw.get(created.id)).secret != sealed
