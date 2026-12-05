from typing import Literal

import attrs

from forze.base.validators import require_bool_flags

from ..base import BaseSpec

# ----------------------- #

AuthzTenancyMode = Literal["global", "require_invocation_tenant"]
"""How runtime authz uses tenant context from :class:`~forze.application.execution.context.invocation.InvocationContext`."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthzSpec(BaseSpec):
    """Specification for authorization behavior on a named route.

    :attr:`tenancy_mode`:
        ``global`` — policy evaluation does not require a bound tenant.
        ``require_invocation_tenant`` — runtime/scoping calls must carry the invocation
        tenant in :class:`~forze.application.contracts.authz.value_objects.decision.AuthzScope` when
        ``ctx.inv.get_tenant()`` is set.
    """

    tenancy_mode: AuthzTenancyMode = "global"
    """How strictly tenant context from the invocation must match policy scope.

    ``global`` (the default) is one catalog for every tenant: a principal-role binding
    holds in every tenant unless it names one (``scope_tenant_id``), and a binding that
    names a tenant holds only while that tenant is bound. This is the shape for a fixed
    catalog, over document ports that are not tenant-aware.

    ``require_invocation_tenant`` is a catalog per tenant: every grant-resolution port
    must be tenant-aware (adapters refuse others at startup), and a call with no tenant
    bound is refused as ``authentication`` / ``tenant_required``.

    ``global`` over tenant-aware ports is neither: storage still partitions those ports by
    the bound tenant and refuses unbound calls; only the adapters' own check is skipped.
    Authz adapters log a warning when constructed that way.
    """

    enforce_principal_active: bool = True
    """When true, inactive policy principals are denied at runtime."""

    enforce_delegation_grant: bool = False
    """When true, a delegated call (a request whose subject carries an ``actor``) additionally
    requires an explicit ``may_act`` grant pairing the actor to the subject — checked via
    :class:`~forze.application.contracts.authz.ports.DelegationPort` *on top of* the
    least-privilege intersection. Off by default (intersection-only); enabling it without a
    wired delegation port is a configuration error (fails loud, never open)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "enforce_principal_active", "enforce_delegation_grant")
