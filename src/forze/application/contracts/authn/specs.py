from collections.abc import Iterable
from datetime import timedelta
from typing import Literal, get_args

import attrs

from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

from ..base import BaseSpec

# ----------------------- #

AuthnMethod = Literal["password", "token", "api_key", "webauthn"]
"""Supported credential families for an authn route."""

# ....................... #

SecondFactor = Literal["totp", "webauthn", "recovery_code", "password"]
"""Second factors a route can offer."""

MfaMode = Literal["off", "optional", "required"]
"""Whether a login asks for a second factor: never, of whoever enrolled one, or of everyone."""

_ASKABLE: frozenset[SecondFactor] = frozenset({"totp", "webauthn", "password"})
"""Factors a login can ask a principal for; recovery codes only stand in for one."""

_ENROLLABLE: frozenset[SecondFactor] = frozenset({"totp", "webauthn"})
"""Factors a principal can enrol while logging in."""


def _second_factor_frozenset(value: Iterable[SecondFactor]) -> frozenset[SecondFactor]:
    """Typed, unlike a bare ``frozenset``, so mypy reads the field's ``__init__`` parameter."""

    return frozenset(value)


_TICKET_TTL_MAX = timedelta(minutes=15)
_TICKET_ATTEMPTS_MAX = 10

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class MfaPolicy:
    """Step-up and second factors on an authn route, and how fresh a check must be to manage
    them. The default registers nothing new.

    A mode other than ``off`` refuses construction (``mfa_policy_unsatisfiable``) when
    ``factors`` hold nothing a login can ask for (``totp``, ``webauthn`` or ``password``:
    recovery codes alone never ask), and ``required`` also when they hold nothing a principal
    can enrol at login (``totp`` or ``webauthn``).
    """

    mode: MfaMode = "off"
    """``off`` never asks; ``optional`` asks a principal holding an offered factor;
    ``required`` asks everyone, and has a principal with none enrol one while logging in.
    Anything but ``off`` registers ``mfa_challenge`` and ``mfa_verify``."""

    reauthentication: bool = False
    """Register the ``reauthenticate`` operation, which checks one factor again for the current
    session and rotates it with a fresh ``auth_time``."""

    factors: frozenset[SecondFactor] = attrs.field(
        default=frozenset(), converter=_second_factor_frozenset
    )
    """Offered factors; each registers its enrolment and management operations."""

    recheck_window: timedelta = timedelta(minutes=5)
    """How recent a factor check must be to disable TOTP or generate recovery codes."""

    passkey_uv_satisfies_mfa: bool = True
    """Whether a passkey verified with user verification completes a login alone."""

    ticket_ttl: timedelta = timedelta(minutes=5)
    """How long a login waits for its second factor; at most 15 minutes."""

    ticket_attempts: int = 3
    """Second-factor attempts one login gets, from 1 to 10."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "passkey_uv_satisfies_mfa")

        unknown = set(self.factors) - set(get_args(SecondFactor))

        if unknown:
            raise exc.configuration(f"MfaPolicy.factors names unknown factors {sorted(unknown)}")

        if self.mode not in get_args(MfaMode):
            raise exc.configuration(
                f"MfaPolicy.mode {self.mode!r} is not one of {get_args(MfaMode)}"
            )

        # The annotations are not enforced at runtime: True is an int, and a number of seconds
        # no timedelta.
        if not isinstance(self.recheck_window, timedelta) or self.recheck_window <= timedelta(0):
            raise exc.configuration("MfaPolicy.recheck_window must be a positive timedelta")

        if (
            not isinstance(self.ticket_ttl, timedelta)
            or not timedelta(0) < self.ticket_ttl <= _TICKET_TTL_MAX
        ):
            raise exc.configuration(
                "MfaPolicy.ticket_ttl must be a positive timedelta of at most 15 minutes"
            )

        if (
            isinstance(self.ticket_attempts, bool)
            or not isinstance(self.ticket_attempts, int)
            or not 1 <= self.ticket_attempts <= _TICKET_ATTEMPTS_MAX
        ):
            raise exc.configuration("MfaPolicy.ticket_attempts must be an integer from 1 to 10")

        if self.mode != "off" and not self.factors & _ASKABLE:
            raise exc.configuration(
                f"MfaPolicy(mode={self.mode!r}) offers nothing a login can ask for: add 'totp', "
                "'webauthn' or 'password' to factors; recovery codes alone never ask.",
                code="mfa_policy_unsatisfiable",
            )

        if self.mode == "required" and not self.factors & _ENROLLABLE:
            raise exc.configuration(
                "MfaPolicy(mode='required') offers nothing a principal can enrol at login: add "
                "'totp' or 'webauthn' to factors, or a principal without a factor could never "
                "log in.",
                code="mfa_policy_unsatisfiable",
            )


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
    """Step-up and second factors offered on this route. With ``password`` enabled, a mode other
    than ``off`` needs ``totp`` or ``webauthn`` among its factors; with ``webauthn`` enabled,
    ``required`` needs ``totp`` unless a passkey verifying its user completes a login alone
    (``mfa_policy_unsatisfiable``)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not self.enabled_methods:
            raise exc.configuration(
                "AuthnSpec.enabled_methods must contain at least one credential family",
            )

        # A password login's first factor is the password, so only TOTP or a passkey is left
        # to ask.
        if (
            self.mfa.mode != "off"
            and "password" in self.enabled_methods
            and not self.mfa.factors & {"totp", "webauthn"}
        ):
            raise exc.configuration(
                f"MfaPolicy(mode={self.mfa.mode!r}) asks a password login for nothing: the "
                "password is its first factor, and recovery codes alone never ask. Add 'totp' "
                "or 'webauthn' to factors.",
                code="mfa_policy_unsatisfiable",
            )

        # Every passkey login then needs a second factor, and a principal holding none but its
        # passkeys could enrol only another passkey, which is the first factor's family.
        if (
            self.mfa.mode == "required"
            and "webauthn" in self.enabled_methods
            and not self.mfa.passkey_uv_satisfies_mfa
            and "totp" not in self.mfa.factors
        ):
            raise exc.configuration(
                "MfaPolicy(mode='required', passkey_uv_satisfies_mfa=False) leaves a passkey "
                "login nothing to enrol but another passkey: add 'totp' to factors, or let a "
                "passkey verifying its user complete a login.",
                code="mfa_policy_unsatisfiable",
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
