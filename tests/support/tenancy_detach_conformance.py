"""Leaving a tenant drops what the principal holds in it, on every tenant management.

One walk, run against the in-memory ``MockTenantManagementPort`` and against
``TenantManagementAdapter`` with its role assignment over mock, Postgres and Mongo documents.
A backend supplies how a grant is made and read: the mock seeds a permission, the real plane
assigns a role. Either way a grant is a key held globally or in one tenant, and what a
principal holds in a tenant is its global keys plus that tenant's.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

from forze.application.contracts.authz import (
    AuthzRequest,
    AuthzScope,
    AuthzSubject,
    RoleAssignmentPort,
)
from forze.application.contracts.tenancy import TenantIdentity, TenantManagementPort
from forze_mock.adapters.identity import MockAuthzDecisionPort

# ----------------------- #

Grant = Callable[[UUID, str, UUID | None], Awaitable[None]]
"""Give the principal a key, globally (``None``) or in one tenant."""

Held = Callable[[UUID, UUID], Awaitable[set[str]]]
"""The keys the principal holds in a tenant: its global ones and that tenant's."""

KEYS = ("everywhere", "analyst")
"""The keys the walk grants, which a real catalog must define as roles."""


async def run_detach_drops_tenant_grants(
    management: TenantManagementPort,
    principal_id: UUID,
    *,
    grant: Grant,
    held: Held,
) -> None:
    t = (await management.provision_tenant(tenant_key="detach-t")).tenant_id
    u = (await management.provision_tenant(tenant_key="detach-u")).tenant_id

    await grant(principal_id, "everywhere", None)
    await grant(principal_id, "analyst", t)
    await grant(principal_id, "analyst", u)
    await management.attach_principal(principal_id, t)
    await management.attach_principal(principal_id, u)

    await management.detach_principal(principal_id, t)

    assert await held(principal_id, t) == {"everywhere"}
    assert await held(principal_id, u) == {"everywhere", "analyst"}
    assert [x.tenant_id for x in await management.list_principal_tenants(principal_id)] == [u]
    assert principal_id not in await management.list_tenant_principals(t)

    # Attached again, the principal starts with nothing held in T.
    await management.attach_principal(principal_id, t)

    assert await held(principal_id, t) == {"everywhere"}


# ....................... #


def seeded_permissions(decision: MockAuthzDecisionPort) -> tuple[Grant, Held]:
    """Grants as the mock keeps them: permissions seeded on *decision*, read by deciding."""

    async def grant(principal_id: UUID, key: str, tenant_id: UUID | None) -> None:
        decision.seed_grant(principal_id, key, tenant_id)

    async def held(principal_id: UUID, tenant_id: UUID) -> set[str]:
        subject = AuthzSubject(principal_id=principal_id)
        scope = AuthzScope(tenant_id=tenant_id)

        return {
            key
            for key in KEYS
            if (
                await decision.authorize(AuthzRequest(subject=subject, action=key, scope=scope))
            ).allowed
        }

    return grant, held


def assigned_roles(ctx: Any, ra: RoleAssignmentPort) -> tuple[Grant, Held]:
    """Grants as the real plane keeps them: roles assigned through *ra*, listed per tenant."""

    async def grant(principal_id: UUID, key: str, tenant_id: UUID | None) -> None:
        scope = None if tenant_id is None else AuthzScope(tenant_id=tenant_id)
        await ra.assign_role(principal_id, key, scope=scope)

    async def held(principal_id: UUID, tenant_id: UUID) -> set[str]:
        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant_id)):
            return {role.role_key for role in await ra.list_roles(principal_id)}

    return grant, held
