"""The Postgres leg of the migration battery: sweep accounting and verify over real rows."""

from __future__ import annotations

import pytest
import pytest_asyncio

from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentQueryDepKey,
)
from forze.application.execution import Deps, ExecutionContext
from forze_postgres.execution.deps import ConfigurablePostgresDocument
from forze_postgres.execution.deps.configs import PostgresDocumentConfig
from forze_postgres.execution.deps.keys import (
    PostgresClientDepKey,
    PostgresIntrospectorDepKey,
)
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.client.client import PostgresClient
from tests.support.crypto_migration_conformance import (
    DOCUMENT_MIGRATION_BATTERY,
    SPEC_NAME,
    DocumentCheck,
    DocumentMigrationHarness,
    crypto_deps,
    spec,
)
from tests.support.execution_context import context_from_deps

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

_DDL = f"""
CREATE TABLE {SPEC_NAME} (
    id uuid PRIMARY KEY,
    rev integer NOT NULL,
    created_at timestamptz NOT NULL,
    last_update_at timestamptz NOT NULL,
    name text NOT NULL,
    secret text NOT NULL
);
"""


def _ctx(pg_client: PostgresClient) -> ExecutionContext:
    configurable = ConfigurablePostgresDocument(
        config=PostgresDocumentConfig(
            read=("public", SPEC_NAME),
            write=("public", SPEC_NAME),
            bookkeeping_strategy="application",
        )
    )

    return context_from_deps(
        Deps.merge(
            crypto_deps(),
            Deps.plain(
                {
                    PostgresClientDepKey: pg_client,
                    PostgresIntrospectorDepKey: PostgresIntrospector(client=pg_client),
                    DocumentQueryDepKey: configurable,
                    DocumentCommandDepKey: configurable,
                }
            ),
        )
    )


@pytest_asyncio.fixture
async def harness(pg_client: PostgresClient) -> DocumentMigrationHarness:
    await pg_client.execute(f"DROP TABLE IF EXISTS {SPEC_NAME} CASCADE;")
    await pg_client.execute(_DDL)

    ctx = _ctx(pg_client)

    return DocumentMigrationHarness(
        query=ctx.document.query(spec()),
        command=ctx.document.command(spec()),
        plain_query=ctx.document.query(spec(encrypted=False)),
        plain_command=ctx.document.command(spec(encrypted=False)),
        backend="postgres",
    )


@pytest.mark.parametrize("check", DOCUMENT_MIGRATION_BATTERY, ids=lambda check: check.__name__)
async def test_document_migration_battery(
    check: DocumentCheck, harness: DocumentMigrationHarness
) -> None:
    await check(harness)
