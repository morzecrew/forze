from __future__ import annotations

from datetime import datetime
from typing import Final
from uuid import UUID

import attrs

from forze.base.exceptions import exc

# ----------------------- #

AMR_MAX_METHODS: Final = 8
"""Most methods an :class:`AuthnContext` may hold; the most a first-party token carries."""

AMR_MAX_LENGTH: Final = 32
"""Longest method name an :class:`AuthnContext` may hold."""


def is_amr_method(value: object) -> bool:
    """Whether *value* is a method name a context can hold: a string of 1 to 32 characters."""

    return isinstance(value, str) and 0 < len(value) <= AMR_MAX_LENGTH


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnContext:
    """How and when the credential's holder last proved who they are.

    Set only by a factor check (a login), carried unchanged by a refresh or a tenant switch,
    and read by step-up guards. An identity without one has made no check that counts.
    """

    amr: frozenset[str] = frozenset()
    """Authentication method references of that check (``pwd`` for a password); at most
    :data:`AMR_MAX_METHODS` names of 1 to :data:`AMR_MAX_LENGTH` characters, so any context
    that can be built can be issued in a token that verifies."""

    auth_time: datetime | None = None
    """When the oldest factor of that check passed; timezone-aware."""

    session_id: str | None = None
    """The issuer's session, when it has one (for first-party tokens, the ``sid`` claim)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        amr: object = self.amr

        if (
            not isinstance(amr, frozenset)
            or len(amr) > AMR_MAX_METHODS  # pyright: ignore[reportUnknownArgumentType]
            or not all(is_amr_method(m) for m in amr)  # pyright: ignore[reportUnknownVariableType]
        ):
            raise exc.internal(
                f"AuthnContext.amr must be a frozenset of at most {AMR_MAX_METHODS} names "
                f"of 1 to {AMR_MAX_LENGTH} characters"
            )

        if self.auth_time is not None and self.auth_time.utcoffset() is None:
            raise exc.internal("AuthnContext.auth_time must be timezone-aware")


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnIdentity:
    """Canonical authenticated subject inside Forze.

    Resolved from a :class:`~forze.application.contracts.authn.value_objects.assertion.VerifiedAssertion`
    by a :class:`~forze.application.contracts.authn.ports.resolution.PrincipalResolverPort`.
    Downstream consumers (use cases, guards, document/tenancy layers) only see this
    principal-only shape. Effective tenant context lives separately on
    :class:`~forze.application.contracts.tenancy.value_objects.TenantIdentity`.
    """

    principal_id: UUID
    """Internal principal identifier; aligns with :class:`~forze.application.contracts.authz.value_objects.PrincipalRef`."""

    actor: AuthnIdentity | None = None
    """The principal *performing* the action when this identity is acted-for on behalf of
    another (delegation / RFC 8693 ``act``). ``principal_id`` is the effective **subject**
    (e.g. the user); ``actor`` is the **agent** doing it. ``None`` means a direct,
    non-delegated call. Chainable for multi-hop delegation."""

    context: AuthnContext | None = attrs.field(default=None, eq=False)
    """How and when this identity's holder last authenticated (its ``auth_time``: when the
    oldest factor of that check passed), copied from the verifier's assertion.
    ``None`` when the credential records no check (an API key, an external token, an identity
    rebuilt from ids across a transport boundary). Outside equality and hashing: two identities
    of one principal and actor are equal however they authenticated."""

    @property
    def is_delegated(self) -> bool:
        """Whether this identity is acting on behalf of another (an actor is attached)."""

        return self.actor is not None

    @property
    def performer_id(self) -> UUID:
        """The principal performing the call: the nearest actor when delegated, else itself."""

        return self.actor.principal_id if self.actor is not None else self.principal_id

    @property
    def actor_ids(self) -> tuple[UUID, ...]:
        """The delegation chain, nearest actor first; empty for a direct call."""

        chain: list[UUID] = []
        actor = self.actor

        while actor is not None:
            chain.append(actor.principal_id)
            actor = actor.actor

        return tuple(chain)
