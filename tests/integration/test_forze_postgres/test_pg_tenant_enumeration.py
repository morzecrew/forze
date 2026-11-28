"""Integration: the tenant walk pages by id on Postgres, and the fan-out visits each tenant once."""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import Deps
from forze_identity.tenancy.adapters.management import TenantManagementAdapter
from forze_identity.tenancy.application.specs import principal_tenant_binding_spec, tenant_spec
from forze_kits.integrations.tenants import each_tenant, for_each_tenant
from forze_postgres.execution.deps import ConfigurablePostgresDocument
from forze_postgres.execution.deps.configs import PostgresDocumentConfig
from forze_postgres.execution.deps.keys import PostgresClientDepKey, PostgresIntrospectorDepKey
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.client.client import PostgresClient
from tests.support.execution_context import context_from_deps

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_each_tenant_walks_by_id_and_the_fan_out_binds_each(
    pg_client: PostgresClient,
) -> None:
    suffix = uuid4().hex[:8]
    base = (
        "id uuid PRIMARY KEY, rev integer NOT NULL, created_at timestamptz NOT NULL, "
        "last_update_at timestamptz NOT NULL"
    )
    await pg_client.execute(
        f"""
        CREATE TABLE tenants_{suffix} ({base}, tenant_key text, is_active boolean NOT NULL);
        CREATE TABLE tenant_bindings_{suffix} (
            {base}, principal_id uuid NOT NULL, tenant_id uuid NOT NULL
        );
        """
    )
    documents = {
        spec.name: ConfigurablePostgresDocument(
            config=PostgresDocumentConfig(
                read=("public", table), write=("public", table), bookkeeping_strategy="application"
            )
        )
        for spec, table in (
            (tenant_spec, f"tenants_{suffix}"),
            (principal_tenant_binding_spec, f"tenant_bindings_{suffix}"),
        )
    }
    ctx = context_from_deps(
        Deps.plain(
            {
                PostgresClientDepKey: pg_client,
                PostgresIntrospectorDepKey: PostgresIntrospector(client=pg_client),
            }
        ).merge(Deps.routed({DocumentQueryDepKey: documents, DocumentCommandDepKey: documents}))
    )
    management = TenantManagementAdapter(
        tenant_qry=ctx.doc.query(tenant_spec),
        tenant_cmd=ctx.doc.command(tenant_spec),
        binding_qry=ctx.doc.query(principal_tenant_binding_spec),
        binding_cmd=ctx.doc.command(principal_tenant_binding_spec),
    )
    tenants = [await management.provision_tenant(tenant_key=f"t{i}") for i in range(5)]
    await management.deactivate_tenant(tenants[1].tenant_id)

    page, left = await management.list_tenants(limit=2, after=min(t.tenant_id for t in tenants))
    walked = [t.tenant_id async for t in each_tenant(management, page_size=2)]
    active = [t.tenant_id async for t in each_tenant(management, active_only=True, page_size=2)]

    assert left == 4 and len(page) == 2
    assert walked == sorted(t.tenant_id for t in tenants)
    assert active == sorted(t.tenant_id for t in tenants if t != tenants[1])

    async def work(tenant: TenantIdentity) -> bool:
        bound = ctx.inv_ctx.get_tenant()
        return bound is not None and bound.tenant_id == tenant.tenant_id

    fan = await for_each_tenant(ctx, each_tenant(management, page_size=2), work, concurrency=2)

    assert fan.results == {t.tenant_id: True for t in tenants}
    assert not fan.failures
