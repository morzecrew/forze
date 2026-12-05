"""Postgres distributed lock integration configuration."""

from typing import final

import attrs

from forze.application.contracts.resolution import RelationSpec, coerce_relation_spec
from forze.application.contracts.tenancy import TenantAwareIntegrationConfig
from forze.base.validators import require_bool_flags

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresDistributedLockConfig(TenantAwareIntegrationConfig):
    """Postgres configuration for
    :class:`~forze_postgres.adapters.dlock.PostgresDistributedLockAdapter`."""

    relation: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Schema-qualified lease table (see the adapter for the expected columns)."""

    tenant_global: bool = False
    """The lock is the deployment's, not a tenant's: a singleton or leadership lock, taken
    from lifecycle hooks with no tenant bound. It sits outside the module's tenant-isolation
    floor, and must be neither ``tenant_aware`` nor resolve its relation per tenant, nor sit
    on a client routed per tenant."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        require_bool_flags(self, "tenant_global")
