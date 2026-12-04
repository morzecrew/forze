"""Integration: a runtime with a spec registry checks forze's own document tables at startup, with
nothing else wired, and a lifecycle module given the deps and the specs checks the rest."""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg import sql
from pydantic import BaseModel

from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry, SpecSource
from forze.application.execution import ExecutionRuntime, build_runtime
from forze.base.exceptions import CoreException
from forze.domain.models import CreateDocumentCmd, Document
from forze_identity.authz.application.specs import principal_role_binding_spec
from forze_postgres import (
    PostgresClient,
    PostgresConfig,
    PostgresDepsModule,
    PostgresLifecycleModule,
    owned_relations,
)
from forze_postgres.execution.lifecycle.document_schema import FRAMEWORK_DOCUMENT_SCHEMA_STEP
from forze_postgres.kernel.catalog.owned import render_sql
from tests.support.framework_documents import document_config
from tests.support.sql_statements import split_sql

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

_BINDINGS = str(principal_role_binding_spec.name)


class _Read(BaseModel):
    id: UUID
    name: str


class _Domain(Document):
    name: str


class _Create(CreateDocumentCmd):
    name: str


_ORDERS: Any = DocumentSpec(
    name="orders", read=_Read, write={"domain": _Domain, "create_cmd": _Create}
)


def _dsn(container: Any) -> str:
    return container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")


def _registry(*, orders: bool = False) -> FrozenSpecRegistry:
    registry = SpecRegistry().register(
        principal_role_binding_spec, source=SpecSource.FRAMEWORK, identity=True
    )

    return (registry.register(_ORDERS) if orders else registry).freeze()


async def _bindings_table(pg_client: PostgresClient, schema: str) -> None:
    deps = PostgresDepsModule(
        client=pg_client, rw_documents={_BINDINGS: document_config(schema, "bindings")}
    )
    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(
        render_sql(owned_relations(deps, specs=_registry()).tables, version="9.9.9")
    ):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]


def _runtime(dsn: str, schema: str, *, orders: bool = False) -> ExecutionRuntime:
    client = PostgresClient()
    documents = {_BINDINGS: document_config(schema, "bindings")}

    if orders:
        documents["orders"] = document_config(schema, "orders")

    deps = PostgresDepsModule(client=client, rw_documents=documents)
    specs = _registry(orders=orders)

    return build_runtime(
        deps,
        lifecycle_modules=PostgresLifecycleModule(
            client=client,
            dsn=dsn,
            config=PostgresConfig(min_size=1, max_size=2),
            # Every bound route in one step; without it the deps module checks the framework one.
            **({"documents": deps, "specs": specs} if orders else {}),
        ),
        specs=specs,
    )


# ....................... #


async def test_a_role_binding_table_without_its_tenant_column_refuses_the_boot(
    pg_client: PostgresClient, postgres_container: Any
) -> None:
    schema = f"startup_checks_{uuid4().hex[:8]}"
    await _bindings_table(pg_client, schema)
    await pg_client.execute(
        sql.SQL("ALTER TABLE {} DROP COLUMN scope_tenant_id").format(
            sql.Identifier(schema, "bindings")
        )
    )
    runtime = _runtime(_dsn(postgres_container), schema)

    with pytest.raises(CoreException) as caught:
        async with runtime.scope():
            pass

    assert caught.value.code == "postgres_schema_validation_failed"
    assert "missing columns ['scope_tenant_id']" in caught.value.summary
    assert "scope_tenant_id was added in forze 0.25.0" in caught.value.summary


async def test_the_same_table_with_the_column_boots(
    pg_client: PostgresClient, postgres_container: Any
) -> None:
    schema = f"startup_checks_{uuid4().hex[:8]}"
    await _bindings_table(pg_client, schema)
    runtime = _runtime(_dsn(postgres_container), schema)

    assert FRAMEWORK_DOCUMENT_SCHEMA_STEP in runtime.lifecycle.graph.steps

    async with runtime.scope():
        assert runtime.ready


async def test_documents_with_specs_checks_the_application_routes_too(
    pg_client: PostgresClient, postgres_container: Any
) -> None:
    schema = f"startup_checks_{uuid4().hex[:8]}"
    await _bindings_table(pg_client, schema)
    # No `name` column: the application's own table has drifted.
    await pg_client.execute(
        sql.SQL(
            "CREATE TABLE {} (id uuid PRIMARY KEY, rev integer NOT NULL, "
            "created_at timestamptz NOT NULL, last_update_at timestamptz NOT NULL)"
        ).format(sql.Identifier(schema, "orders"))
    )
    runtime = _runtime(_dsn(postgres_container), schema, orders=True)

    with pytest.raises(CoreException) as caught:
        async with runtime.scope():
            pass

    assert "orders read" in caught.value.summary
    assert "missing columns ['name']" in caught.value.summary


async def test_one_boot_names_a_drifted_framework_table_and_an_application_one(
    pg_client: PostgresClient, postgres_container: Any
) -> None:
    schema = f"startup_checks_{uuid4().hex[:8]}"
    await _bindings_table(pg_client, schema)
    await pg_client.execute(
        sql.SQL("ALTER TABLE {} DROP COLUMN scope_tenant_id").format(
            sql.Identifier(schema, "bindings")
        )
    )
    await pg_client.execute(
        sql.SQL(
            "CREATE TABLE {} (id uuid PRIMARY KEY, rev integer NOT NULL, "
            "created_at timestamptz NOT NULL, last_update_at timestamptz NOT NULL)"
        ).format(sql.Identifier(schema, "orders"))
    )
    runtime = _runtime(_dsn(postgres_container), schema, orders=True)

    with pytest.raises(CoreException) as caught:
        async with runtime.scope():
            pass

    assert caught.value.code == "postgres_schema_documents_refused"
    assert "scope_tenant_id was added in forze 0.25.0" in caught.value.summary
    assert "missing columns ['name']" in caught.value.summary
