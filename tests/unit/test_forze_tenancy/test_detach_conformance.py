"""Leaving a tenant drops what the principal holds in it: the mock and the real plane agree.

The Postgres and Mongo legs run the same walk in their integration suites.
"""

from __future__ import annotations

from uuid import uuid4

import attrs
import pytest

from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.identity import MockAuthzDecisionPort, MockTenantManagementPort
from forze_mock.execution.module import MockIdentityConfig
from tests.support.authz_grants import seeded_role_assignment
from tests.support.execution_context import context_from_modules
from tests.support.tenancy_detach_conformance import (
    assigned_roles,
    run_detach_drops_tenant_grants,
    seeded_permissions,
)
from tests.support.tenant_memberships import management

pytestmark = [pytest.mark.unit, pytest.mark.asyncio]


async def test_the_mock_tenant_management() -> None:
    state = MockState()
    grant, held = seeded_permissions(MockAuthzDecisionPort(state=state))

    await run_detach_drops_tenant_grants(
        MockTenantManagementPort(state=state), uuid4(), grant=grant, held=held
    )


async def test_the_mock_leaves_another_authz_routes_grants_alone() -> None:
    # The real plane revokes on the one authz route TenancyDepsModule names.
    state = MockState()
    management = MockTenantManagementPort(state=state)
    principal, tenant = uuid4(), (await management.provision_tenant()).tenant_id
    other = MockAuthzDecisionPort(state=state, route="other")
    other.seed_grant(principal, "analyst", tenant)
    _, held = seeded_permissions(other)
    await management.attach_principal(principal, tenant)

    await management.detach_principal(principal, tenant)

    assert await held(principal, tenant) == {"analyst"}


async def test_the_mock_keeps_the_grants_with_no_authz_route() -> None:
    # As detach_keeps_roles=True keeps the real plane's roles.
    state = MockState()
    management = MockTenantManagementPort(state=state, authz_route=None)
    principal, tenant = uuid4(), (await management.provision_tenant()).tenant_id
    grant, held = seeded_permissions(MockAuthzDecisionPort(state=state))
    await grant(principal, "analyst", tenant)
    await management.attach_principal(principal, tenant)

    await management.detach_principal(principal, tenant)

    assert await held(principal, tenant) == {"analyst"}


async def test_leaving_a_tenant_the_mock_never_made_still_drops_its_grants() -> None:
    # The real plane revokes the roles before it looks for a membership.
    state = MockState()
    principal, tenant = uuid4(), uuid4()
    grant, held = seeded_permissions(MockAuthzDecisionPort(state=state))
    await grant(principal, "analyst", tenant)

    await MockTenantManagementPort(state=state).detach_principal(principal, tenant)

    assert await held(principal, tenant) == set()


async def test_the_mock_module_drops_grants_on_the_route_it_names() -> None:
    module = MockDepsModule(
        identity=MockIdentityConfig(
            authz_routes=frozenset({"main", "other"}), detach_authz_route="other"
        )
    )
    grant, held = seeded_permissions(MockAuthzDecisionPort(state=module.state, route="other"))
    main_grant, main_held = seeded_permissions(MockAuthzDecisionPort(state=module.state))
    management = context_from_modules(module).tenancy.require_manager("main")
    principal, tenant = uuid4(), (await management.provision_tenant()).tenant_id
    await grant(principal, "analyst", tenant)
    await main_grant(principal, "analyst", tenant)
    await management.attach_principal(principal, tenant)

    await management.detach_principal(principal, tenant)

    assert await held(principal, tenant) == set()
    assert await main_held(principal, tenant) == {"analyst"}


async def test_the_real_plane_over_mock_documents() -> None:
    ctx = context_from_modules(MockDepsModule())
    ra, principal_id = await seeded_role_assignment(ctx)
    adapter = attrs.evolve(management(ctx), role_assignment=ra)
    grant, held = assigned_roles(ctx, ra)

    await run_detach_drops_tenant_grants(adapter, principal_id, grant=grant, held=held)
