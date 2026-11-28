"""Leaving a tenant drops what the principal holds in it: the mock and the real plane agree.

The Postgres and Mongo legs run the same walk in their integration suites.
"""

from __future__ import annotations

from uuid import uuid4

import attrs
import pytest

from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.identity import MockAuthzDecisionPort, MockTenantManagementPort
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


async def test_the_real_plane_over_mock_documents() -> None:
    ctx = context_from_modules(MockDepsModule())
    ra, principal_id = await seeded_role_assignment(ctx)
    adapter = attrs.evolve(management(ctx), role_assignment=ra)
    grant, held = assigned_roles(ctx, ra)

    await run_detach_drops_tenant_grants(adapter, principal_id, grant=grant, held=held)
