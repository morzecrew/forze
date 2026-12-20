"""Integration: the security floor on Postgres. ``forze schema sql --specs`` prints its table,
the framework table check covers it, the records round-trip, and a process boots against them:
a rollback below the persisted floor is refused at startup.
"""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import pytest
from psycopg import sql

from forze.application.contracts.crypto import (
    CryptoPolicy,
    KeyRef,
    SecurityFloorDepKey,
    StaticKeyDirectory,
    security_floor_contributions,
)
from forze.application.execution import CryptoDepsModule, ExecutionRuntime, build_runtime
from forze.application.execution.crypto.floor import (
    SECURITY_FLOOR_STEP,
    init_security_floor,
    raise_security_floor,
)
from forze.base.exceptions import CoreException
from forze_mock import MockKeyManagement
from forze_postgres import (
    PostgresClient,
    PostgresConfig,
    PostgresDepsModule,
    PostgresLifecycleModule,
    owned_relations,
)
from forze_postgres.execution.lifecycle.document_schema import FRAMEWORK_DOCUMENT_SCHEMA_STEP
from forze_postgres.kernel.catalog.owned import render_sql
from tests.support.execution_context import context_from_deps
from tests.support.framework_documents import document_config
from tests.support.security_floor_conformance import SECURITY_FLOOR_BATTERY, Check, audit_deps
from tests.support.sql_statements import split_sql

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

_FLOOR = "security_floor"


def _dsn(container: Any) -> str:
    return container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")


async def _table(pg_client: PostgresClient) -> str:
    """A fresh schema holding the floor table as the render prints it; returns the schema."""

    schema = f"security_floor_{uuid4().hex[:8]}"
    deps = PostgresDepsModule(
        client=pg_client, rw_documents={_FLOOR: document_config(schema, _FLOOR)}
    )
    relations = owned_relations(deps, specs=security_floor_contributions().freeze())
    rendered = render_sql(relations.tables, version="9.9.9")

    assert [relation.name for relation in relations.documents] == [_FLOOR]
    assert f"CREATE TABLE {schema}.{_FLOOR} (" in rendered

    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(rendered):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    return schema


def _runtime(dsn: str, schema: str, *, epoch: int) -> ExecutionRuntime:
    client = PostgresClient()

    return build_runtime(
        (
            PostgresDepsModule(
                client=client, rw_documents={_FLOOR: document_config(schema, _FLOOR)}
            ),
            CryptoDepsModule(
                kms=MockKeyManagement(),
                directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
                required_crypto=CryptoPolicy(name="app", epoch=epoch),
                floor_record=True,
            ),
        ),
        lifecycle_modules=PostgresLifecycleModule(
            client=client, dsn=dsn, config=PostgresConfig(min_size=1, max_size=2)
        ),
        # Waves run at once: the floor step must still wait for the pool.
        lifecycle_concurrent=True,
        specs=security_floor_contributions(),
    )


# ....................... #


@pytest.mark.parametrize("check", SECURITY_FLOOR_BATTERY, ids=lambda check: check.__name__)
async def test_the_battery(check: Check, pg_client: PostgresClient) -> None:
    schema = await _table(pg_client)
    deps = PostgresDepsModule(
        client=pg_client, rw_documents={_FLOOR: document_config(schema, _FLOOR)}
    )

    await check(context_from_deps(deps(), audit_deps()))


async def test_a_rollback_below_the_persisted_floor_is_refused_at_startup(
    pg_client: PostgresClient, postgres_container: Any
) -> None:
    schema = await _table(pg_client)
    dsn = _dsn(postgres_container)
    current = _runtime(dsn, schema, epoch=3)

    assert {SECURITY_FLOOR_STEP, FRAMEWORK_DOCUMENT_SCHEMA_STEP} <= set(
        current.lifecycle.graph.steps
    )

    async with current.scope():
        ctx = current.get_context()
        floor = ctx.deps.provide(SecurityFloorDepKey)
        assert floor.status == "uninitialized"

        await init_security_floor(ctx, floor, reason="first")
        await raise_security_floor(ctx, floor, to=3, reason="policy 3 shipped")

    async with _runtime(dsn, schema, epoch=3).scope():
        pass

    with pytest.raises(CoreException) as caught:
        async with _runtime(dsn, schema, epoch=2).scope():
            pass

    assert caught.value.code == "core.crypto.policy_below_floor"
