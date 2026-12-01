"""The second-factor scenarios on Postgres, over the tables the recipe renders.

The mock leg is ``tests/unit/test_forze_identity/authn/test_second_factor_mock_store.py``.
"""

from __future__ import annotations

from uuid import uuid4

import pytest
from psycopg import sql

from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.application.execution import Deps, ExecutionContext
from forze_postgres import PostgresDepsModule, owned_relations
from forze_postgres.execution.deps import ConfigurablePostgresDocument
from forze_postgres.execution.deps.keys import PostgresClientDepKey, PostgresIntrospectorDepKey
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.catalog.owned import render_sql
from forze_postgres.kernel.client.client import PostgresClient
from tests.support.execution_context import context_from_deps
from tests.support.framework_documents import document_config
from tests.support.second_factor_conformance import (
    SECOND_FACTOR_SPECS,
    run_challenge_store_scenario,
    run_mfa_ticket_concurrency_scenario,
    run_recovery_concurrency_scenario,
    run_totp_concurrency_scenario,
)
from tests.support.sql_statements import split_sql

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


async def _context(pg_client: PostgresClient) -> ExecutionContext:
    schema = f"second_factors_{uuid4().hex[:8]}"
    configs = {
        str(spec.name): document_config(schema, str(spec.name)) for spec in SECOND_FACTOR_SPECS
    }
    relations = owned_relations(
        PostgresDepsModule(client=pg_client, rw_documents=configs),
        specs=SpecRegistry()
        .register(*SECOND_FACTOR_SPECS, source=SpecSource.FRAMEWORK, identity=True)
        .freeze(),
    )
    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(render_sql(relations.tables, version="9.9.9")):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    routes = {name: ConfigurablePostgresDocument(config=config) for name, config in configs.items()}

    return context_from_deps(
        Deps.plain(
            {
                PostgresClientDepKey: pg_client,
                PostgresIntrospectorDepKey: PostgresIntrospector(client=pg_client),
            }
        ).merge(Deps.routed({DocumentQueryDepKey: routes, DocumentCommandDepKey: routes}))
    )


async def test_the_challenge_store(pg_client: PostgresClient) -> None:
    await run_challenge_store_scenario(await _context(pg_client))


async def test_one_totp_code_verified_twice_at_once_passes_once(pg_client: PostgresClient) -> None:
    await run_totp_concurrency_scenario(await _context(pg_client))


async def test_recovery_codes_under_concurrency(pg_client: PostgresClient) -> None:
    await run_recovery_concurrency_scenario(await _context(pg_client))


async def test_a_login_ticket_is_used_once_within_its_attempts(pg_client: PostgresClient) -> None:
    await run_mfa_ticket_concurrency_scenario(await _context(pg_client))
