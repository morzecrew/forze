"""Postgres against the unique ``required_indexes`` battery, on the table the schema render
prints for the spec, so its unique indexes are the ones forze declares.

The mock leg is ``tests/unit/test_forze_mock/test_mock_unique_index_conformance.py``.
"""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import Deps, ExecutionContext
from forze_postgres.execution.deps import ConfigurablePostgresDocument
from forze_postgres.execution.deps.configs import PostgresDocumentConfig
from forze_postgres.execution.deps.keys import PostgresClientDepKey, PostgresIntrospectorDepKey
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.client.client import PostgresClient
from tests.support.execution_context import context_from_deps
from tests.support.owned_schema import create_document_table
from tests.support.unique_index_conformance import (
    UNIQUE_INDEX_SPEC,
    assert_unique_indexes,
    assert_unique_per_tenant,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


async def _context(pg_client: PostgresClient, *, tenant_aware: bool = False) -> ExecutionContext:
    table = f"pg_unique_{uuid4().hex[:10]}"
    await create_document_table(
        pg_client, UNIQUE_INDEX_SPEC, "public", table, tenant_aware=tenant_aware
    )
    doc = ConfigurablePostgresDocument(
        config=PostgresDocumentConfig(
            read=("public", table),
            write=("public", table),
            bookkeeping_strategy="application",
            tenant_aware=tenant_aware,
        )
    )

    return context_from_deps(
        Deps.plain(
            {
                PostgresClientDepKey: pg_client,
                PostgresIntrospectorDepKey: PostgresIntrospector(client=pg_client),
                DocumentQueryDepKey: doc,
                DocumentCommandDepKey: doc,
            }
        )
    )


@pytest.mark.conformance(plane="unique_indexes", engine="postgres")
async def test_unique_index_battery(pg_client: PostgresClient) -> None:
    ctx = await _context(pg_client)

    await assert_unique_indexes(
        ctx.document.command(UNIQUE_INDEX_SPEC),
        ctx.document.query(UNIQUE_INDEX_SPEC),
        update_matching=True,
    )


async def test_a_unique_index_holds_per_tenant(pg_client: PostgresClient) -> None:
    await assert_unique_per_tenant(await _context(pg_client, tenant_aware=True))
