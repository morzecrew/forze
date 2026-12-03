"""The passkey scenarios on Postgres, over the tables the recipe renders.

The mock leg is ``tests/unit/test_forze_identity/authn/test_webauthn_mock_store.py``. Only this
leg runs the concurrent duplicate: the unique index decides it, and Postgres is the store whose
startup validation requires the index.
"""

from __future__ import annotations

from uuid import uuid4

import pytest
from psycopg import sql

from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution import Deps, ExecutionContext
from forze_postgres import PostgresDepsModule, owned_relations
from forze_postgres.execution.deps import ConfigurablePostgresDocument, postgres_txmanager
from forze_postgres.execution.deps.keys import PostgresClientDepKey, PostgresIntrospectorDepKey
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.catalog.owned import render_sql
from forze_postgres.kernel.client.client import PostgresClient
from tests.support.execution_context import context_from_deps
from tests.support.framework_documents import document_config
from tests.support.sql_statements import split_sql
from tests.support.webauthn_conformance import (
    WEBAUTHN_SPECS,
    run_bound_assertion_scenario,
    run_concurrent_duplicate_scenario,
    run_concurrent_login_scenario,
    run_enrolment_race_scenario,
    run_paging_scenario,
    run_passkey_scenario,
    run_refused_enrolment_registration_scenario,
    run_relying_party_scenario,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

TX = "default"

# ----------------------- #


async def _context(pg_client: PostgresClient, schema: str | None = None) -> ExecutionContext:
    schema = schema or f"passkeys_{uuid4().hex[:8]}"
    configs = {str(spec.name): document_config(schema, str(spec.name)) for spec in WEBAUTHN_SPECS}
    relations = owned_relations(
        PostgresDepsModule(client=pg_client, rw_documents=configs),
        specs=SpecRegistry()
        .register(*WEBAUTHN_SPECS, source=SpecSource.FRAMEWORK, identity=True)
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
        )
        .merge(Deps.routed({DocumentQueryDepKey: routes, DocumentCommandDepKey: routes}))
        .merge(Deps.routed({TransactionManagerDepKey: {TX: postgres_txmanager}}))
    )


async def test_register_log_in_revoke_and_deactivate(pg_client: PostgresClient) -> None:
    await run_passkey_scenario(await _context(pg_client))


async def test_concurrent_logins_of_one_passkey(pg_client: PostgresClient) -> None:
    await run_concurrent_login_scenario(await _context(pg_client))


async def test_one_credential_id_registered_twice_at_once(pg_client: PostgresClient) -> None:
    await run_concurrent_duplicate_scenario(await _context(pg_client))


async def test_a_list_past_one_page(pg_client: PostgresClient) -> None:
    await run_paging_scenario(await _context(pg_client))


async def test_a_bound_check_after_a_first_factor(pg_client: PostgresClient) -> None:
    await run_bound_assertion_scenario(await _context(pg_client))


async def test_one_enrolment_ticket_verified_twice_at_once_stores_one_passkey(
    pg_client: PostgresClient,
) -> None:
    await run_enrolment_race_scenario(await _context(pg_client))


async def test_a_refused_enrolment_registration_keeps_its_ceremony_in_a_transaction(
    pg_client: PostgresClient,
) -> None:
    await run_refused_enrolment_registration_scenario(await _context(pg_client), TX)


async def test_each_passkey_keeps_its_relying_party_and_a_null_one_is_the_primarys(
    pg_client: PostgresClient,
) -> None:
    schema = f"passkeys_{uuid4().hex[:8]}"

    async def forget_rp_id(credential_id: str) -> None:
        await pg_client.execute(
            sql.SQL("UPDATE {} SET rp_id = NULL WHERE credential_id = %s").format(
                sql.Identifier(schema, "authn_webauthn_credentials")
            ),
            (credential_id,),
        )

    await run_relying_party_scenario(await _context(pg_client, schema), forget_rp_id)
