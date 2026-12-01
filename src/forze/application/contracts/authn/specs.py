from datetime import timedelta
from typing import Literal, get_args

import attrs

from forze.base.exceptions import exc

from ..base import BaseSpec

# ----------------------- #

AuthnMethod = Literal["password", "token", "api_key", "webauthn"]
"""Supported credential families for an authn route."""

# ....................... #

SecondFactor = Literal["totp", "recovery_code"]
"""Second factors a route can offer."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class MfaPolicy:
    """Step-up and second factors on an authn route, and how fresh a check must be to manage
    them. The default registers nothing new.
    """

    reauthentication: bool = False
    """Register the ``reauthenticate`` operation, which checks one factor again for the current
    session and rotates it with a fresh ``auth_time``."""

    factors: frozenset[SecondFactor] = attrs.field(default=frozenset(), converter=frozenset)
    """Offered factors; each registers its enrolment and management operations."""

    recheck_window: timedelta = timedelta(minutes=5)
    """How recent a factor check must be to disable TOTP or generate recovery codes."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        unknown = set(self.factors) - set(get_args(SecondFactor))

        if unknown:
            raise exc.configuration(f"MfaPolicy.factors names unknown factors {sorted(unknown)}")

        if self.recheck_window <= timedelta(0):
            raise exc.configuration("MfaPolicy.recheck_window must be positive")


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnSpec(BaseSpec):
    """Specification for authentication behavior on a named route.

    The spec advertises which credential families a route accepts; resolving the actual
    implementations is the dep layer's job. Verifiers and the principal resolver are
    registered per route under the spec's name, which is how external IdPs (Firebase,
    Casdoor, generic OIDC) plug in without changing this contract.
    """

    enabled_methods: frozenset[AuthnMethod] = attrs.field(
        factory=lambda: frozenset({"token"}),
    )
    """Credential families enabled for this route. ``AuthnPort`` raises when invoked with a disabled method."""

    mfa: MfaPolicy = attrs.field(factory=MfaPolicy)
    """Step-up and second factors offered on this route."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not self.enabled_methods:
            raise exc.configuration(
                "AuthnSpec.enabled_methods must contain at least one credential family",
            )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class RevocationStatesSpec(BaseSpec):
    """Specification of a revocation states route; ``name`` is the route."""


# ....................... #


def refuse_tenant_scoped_revocation_states(*, tenant_aware: bool, per_tenant: bool) -> None:
    """Refuse a revocation states route scoped per tenant.

    The states belong to a principal, across tenants, and a token is verified before any
    tenant is bound, so a route scoped per tenant would fail every read.

    :param tenant_aware: Whether the route is tenant-aware.
    :param per_tenant: Whether the route resolves its namespace per tenant.
    :raises CoreException: ``configuration`` (``revocation_states.tenant_scoped_route``).
    """

    if tenant_aware or per_tenant:
        raise exc.configuration(
            "Revocation states cannot be tenant-scoped: they belong to a principal, across "
            "tenants, and are read before a tenant is bound. Wire them without tenant_aware "
            "and with a static namespace.",
            code="revocation_states.tenant_scoped_route",
        )
