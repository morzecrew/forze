from collections.abc import Sequence
from typing import Any, final
from uuid import UUID

import attrs

from forze.application.contracts.authz import RoleAssignmentPort
from forze.application.contracts.document import DocumentCommandPort, DocumentQueryPort
from forze.application.contracts.tenancy import (
    TenantIdentity,
    TenantManagementPort,
    TenantProvisionerPort,
)
from forze.base.exceptions import exc
from forze_identity._secure_spec import forbid_cache_and_history

from ..application.specs import principal_tenant_binding_spec, tenant_spec
from ..domain.models.principal_tenant_binding import (
    CreatePrincipalTenantBindingCmd,
    PrincipalTenantBinding,
    ReadPrincipalTenantBinding,
)
from ..domain.models.tenant import (
    CreateTenantCmd,
    ReadTenant,
    Tenant,
    UpdateTenantCmd,
)

# ----------------------- #

_BINDING_PAGE_SIZE = 200
"""Page size for fully draining membership bindings (selector / admin lists must not truncate)."""


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class TenantManagementAdapter(TenantManagementPort):
    """Document-backed :class:`~forze.application.contracts.tenancy.TenantManagementPort`."""

    tenant_qry: DocumentQueryPort[ReadTenant]
    tenant_cmd: DocumentCommandPort[ReadTenant, Tenant, CreateTenantCmd, UpdateTenantCmd]
    binding_qry: DocumentQueryPort[ReadPrincipalTenantBinding]
    binding_cmd: DocumentCommandPort[
        ReadPrincipalTenantBinding,
        PrincipalTenantBinding,
        CreatePrincipalTenantBindingCmd,
        Any,
    ]
    provisioner: TenantProvisionerPort | None = None
    """Optional per-tenant infrastructure provisioner run on :meth:`provision_tenant`.

    When set, onboarding creates the tenant record then ensures its resources (bucket /
    schema / dataset) exist — so the ``namespace``/``dedicated`` isolation tiers don't assume
    hand-provisioned infrastructure. ``None`` (the default) leaves onboarding record-only.
    """

    role_assignment: RoleAssignmentPort | None = None
    """The authz plane's role assignment; :meth:`detach_principal` revokes the roles the
    principal holds in the tenant through it before removing the membership. ``None`` keeps
    them."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.tenant_qry.spec.name != tenant_spec.name:
            raise exc.internal("tenant_qry spec must match tenant_spec")

        if self.tenant_cmd.spec.name != tenant_spec.name:
            raise exc.internal("tenant_cmd spec must match tenant_spec")

        if self.binding_qry.spec.name != principal_tenant_binding_spec.name:
            raise exc.internal("binding_qry spec must match principal_tenant_binding_spec")

        if self.binding_cmd.spec.name != principal_tenant_binding_spec.name:
            raise exc.internal("binding_cmd spec must match principal_tenant_binding_spec")

        forbid_cache_and_history(
            self.tenant_qry.spec,
            self.tenant_cmd.spec,
            label="Tenant",
        )
        forbid_cache_and_history(
            self.binding_qry.spec,
            self.binding_cmd.spec,
            label="Principal-tenant binding",
        )

    # ....................... #

    async def provision_tenant(
        self,
        *,
        tenant_key: str | None = None,
    ) -> TenantIdentity:
        row = await self.tenant_cmd.create(CreateTenantCmd(tenant_key=tenant_key))
        identity = TenantIdentity(tenant_id=row.id, tenant_key=row.tenant_key)

        # Record first, then infrastructure: a provisioner failure leaves the record so the
        # idempotent provisioning can be retried.
        if self.provisioner is not None:
            await self.provisioner.provision(identity)

        return identity

    # ....................... #

    async def attach_principal(self, principal_id: UUID, tenant_id: UUID) -> None:
        dup = await self.binding_qry.find_many(
            filters={
                "$values": {
                    "principal_id": principal_id,
                    "tenant_id": tenant_id,
                },
            },
            pagination={"limit": 1},
        )

        if dup.hits:
            return

        await self.binding_cmd.create(
            CreatePrincipalTenantBindingCmd(
                principal_id=principal_id,
                tenant_id=tenant_id,
            ),
            return_new=False,
        )

    # ....................... #

    async def detach_principal(self, principal_id: UUID, tenant_id: UUID) -> None:
        # Roles first: a failure between the steps leaves a member without roles here, never
        # a former member who still holds them.
        if self.role_assignment is not None:
            await self.role_assignment.revoke_tenant_roles(principal_id, tenant_id=tenant_id)

        bindings = await self._all_bindings(
            {"$values": {"principal_id": principal_id, "tenant_id": tenant_id}},
        )

        for hit in bindings:
            await self.binding_cmd.kill(hit.id)

    # ....................... #

    async def _all_bindings(self, filters: Any) -> list[ReadPrincipalTenantBinding]:
        """Page through *every* binding matching *filters*.

        Membership lists feed the tenant selector and admin member list, so they must drain to
        exhaustion rather than silently truncate at the default page size. Read by cursor, not
        offset: Firestore refuses an offset past the first page.
        """

        hits: list[ReadPrincipalTenantBinding] = []

        async for batch in self.binding_qry.find_stream(
            filters=filters, chunk_size=_BINDING_PAGE_SIZE
        ):
            hits.extend(batch)

        return hits

    # ....................... #

    async def list_principal_tenants(
        self,
        principal_id: UUID,
    ) -> Sequence[TenantIdentity]:
        """The active tenants *principal_id* belongs to, in the order its memberships are read.

        The tenants are read together rather than one per membership; a membership naming a
        tenant that does not exist raises not-found.
        """

        bindings = await self._all_bindings({"$values": {"principal_id": principal_id}})
        tenants = {
            row.id: row
            for row in await self.tenant_qry.get_many(sorted({b.tenant_id for b in bindings}))
        }

        return [
            TenantIdentity(tenant_id=tenant.id, tenant_key=tenant.tenant_key)
            for tenant in (tenants[b.tenant_id] for b in bindings)
            if tenant.is_active
        ]

    # ....................... #

    async def list_tenant_principals(
        self,
        tenant_id: UUID,
    ) -> Sequence[UUID]:
        bindings = await self._all_bindings({"$values": {"tenant_id": tenant_id}})

        return [bind.principal_id for bind in bindings]

    # ....................... #

    async def list_tenants(
        self,
        limit: int = 100,
        offset: int = 0,
        *,
        active_only: bool = False,
        after: UUID | None = None,
    ) -> tuple[Sequence[TenantIdentity], int]:
        # Unfiltered by default: a deactivated tenant is a flag on a row, not a deleted row,
        # so its data is all still there and a sweep that skipped it would drop real records
        # and report success.
        values: dict[str, Any] = {}

        if active_only:
            values["is_active"] = True

        if after is not None:
            values["id"] = {"$gt": after}

        filters: Any = {"$values": values} if values else None

        # Ordered by id so the offset walk is stable and pages do not overlap or gap. (Rows are
        # not moving during an export — the fleet is stopped — but an admin paging a live
        # deployment gets a coherent list rather than whatever order the backend felt like.)
        page = await self.tenant_qry.find_page(
            filters=filters,
            pagination={"limit": limit, "offset": offset},
            sorts={"id": "asc"},
        )

        return (
            [TenantIdentity(tenant_id=row.id, tenant_key=row.tenant_key) for row in page.hits],
            page.count,
        )

    # ....................... #

    async def deactivate_tenant(self, tenant_id: UUID) -> None:
        row = await self.tenant_qry.get(tenant_id)

        await self.tenant_cmd.update(
            tenant_id,
            row.rev,
            UpdateTenantCmd(is_active=False),
            return_new=False,
        )

    # ....................... #

    async def deprovision_tenant(self, tenant_id: UUID) -> None:
        if self.provisioner is None:
            return

        row = await self.tenant_qry.get(tenant_id)

        await self.provisioner.deprovision(
            TenantIdentity(tenant_id=row.id, tenant_key=row.tenant_key)
        )
