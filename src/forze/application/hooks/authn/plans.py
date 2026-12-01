"""Wire authentication requirements into operation plans."""

from datetime import timedelta
from typing import Any, Final, final

import attrs

from forze.application.contracts.authn import (
    AMR_MAX_LENGTH,
    AuthnContext,
    AuthnIdentity,
    is_amr_method,
)
from forze.application.contracts.execution import Before, BeforeFactory, BeforeStep
from forze.application.execution.context import ExecutionContext
from forze.base.exceptions import exc
from forze.base.primitives import StrKey, utcnow

from .._base import authentication_guard_before, required_guard_step

# ----------------------- #

AUTHN_PRINCIPAL: Final = "authn.principal"
"""The canonical authentication step id, and the capability that step provides."""

_AUTH_TIME_LEEWAY: Final = timedelta(seconds=10)
"""How far in the future an ``auth_time`` may lie, for clock skew; the access-token leeway."""


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnRequired(BeforeFactory):
    """Before-hook factory that requires a bound :class:`~forze.application.contracts.authn.AuthnIdentity`."""

    def __call__(self, ctx: ExecutionContext) -> Before[Any]:
        return authentication_guard_before(
            ctx,
            lambda c: c.inv_ctx.get_authn(),
            message="Authentication required",
            code="auth_required",
        )

    # ....................... #

    def requires_authn(self) -> bool:
        """Marker (:class:`~forze.application.contracts.execution.DeclaresAuthn`):
        this hook demands a bound principal."""

        return True

    # ....................... #

    def to_step(
        self,
        *,
        step_id: StrKey = AUTHN_PRINCIPAL,
        requires: tuple[StrKey, ...] = (),
        provides: tuple[StrKey, ...] | None = None,
        depends_on: tuple[StrKey, ...] = (),
        priority: int = 10,
    ) -> BeforeStep:
        """Build a :class:`BeforeStep` using this factory.

        The canonical step (the default *step_id*) provides the ``authn.principal``
        capability, which :meth:`~forze.application.hooks.authz.AuthzBeforeAuthorize.to_step`
        requires by default, so an authorization step in the same plan runs after it. A step
        under any other id provides nothing unless *provides* says so, so a kit's step and an
        app's own can share a plan without both claiming the capability.
        """

        if provides is None:
            provides = (AUTHN_PRINCIPAL,) if step_id == AUTHN_PRINCIPAL else ()

        return required_guard_step(
            self,
            step_id=step_id,
            requires=requires,
            provides=provides,
            depends_on=depends_on,
            priority=priority,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class RecentAuthRequired(BeforeFactory):
    """Require a bound identity whose last check is recent and used an accepted method.

    Reads :attr:`~forze.application.contracts.authn.AuthnIdentity.context`, which only a factor
    check sets (a login); a refresh or a tenant switch carries it unchanged. An identity that
    crossed a boundary rebuilding it from ids (MCP, Temporal, Inngest, a durable run), or that
    an API key authenticated, has none and is refused: the guard fails closed off HTTP.

    No bound identity raises ``auth_required``, as :class:`AuthnRequired` does. A delegated
    identity, one with no context or no ``auth_time``, an ``auth_time`` more than 10 seconds in
    the future, one older than :attr:`max_age`, or a check that used none of :attr:`amr` raises
    ``insufficient_user_authentication``: an ``authentication`` error, so a 401; an app whose
    client refreshes on every 401 maps the code to 403 through ``status_by_code``.
    """

    max_age: timedelta
    """How long ago the last check may have passed; positive."""

    amr: frozenset[str] = frozenset()
    """Methods of which the check must have used at least one; empty accepts any. Each is a
    name a context can hold, 1 to 32 characters, or the guard would refuse every caller."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        max_age: object = self.max_age
        amr: object = self.amr

        if not isinstance(max_age, timedelta) or max_age <= timedelta(0):
            raise exc.configuration("RecentAuthRequired.max_age must be a positive timedelta")

        if not isinstance(amr, frozenset) or not all(is_amr_method(m) for m in amr):  # pyright: ignore[reportUnknownVariableType]
            raise exc.configuration(
                f"RecentAuthRequired.amr must be a frozenset of names of 1 to {AMR_MAX_LENGTH} "
                "characters"
            )

    # ....................... #

    def __call__(self, ctx: ExecutionContext) -> Before[Any]:
        async def _before(args: Any) -> None:
            _ = args

            identity = ctx.inv_ctx.get_authn()

            if identity is None:
                raise exc.authentication("Authentication required", code="auth_required")

            if not self._satisfied_by(_own_check(identity)):
                raise exc.authentication(
                    "Recent authentication required",
                    code="insufficient_user_authentication",
                )

        return _before

    # ....................... #

    def _satisfied_by(self, context: AuthnContext | None) -> bool:
        """Whether *context* records a check that is recent, not future-dated, and used one of
        :attr:`amr` (any method when it is empty)."""

        auth_time = context.auth_time if context is not None else None

        if context is None or auth_time is None:
            return False

        now = utcnow()

        if auth_time > now + _AUTH_TIME_LEEWAY or now - auth_time > self.max_age:
            return False

        return not self.amr or not self.amr.isdisjoint(context.amr)

    # ....................... #

    def requires_authn(self) -> bool:
        """Marker (:class:`~forze.application.contracts.execution.DeclaresAuthn`):
        this hook demands a bound principal."""

        return True

    # ....................... #

    def to_step(
        self,
        *,
        step_id: StrKey = "authn.recent",
        requires: tuple[StrKey, ...] = (AUTHN_PRINCIPAL,),
        depends_on: tuple[StrKey, ...] = (),
        priority: int = 20,
    ) -> BeforeStep:
        """Build a :class:`BeforeStep` using this factory.

        It requires the ``authn.principal`` capability, so it runs after the authentication
        step; a plan with no such step refuses to freeze. It provides nothing.
        """

        return required_guard_step(
            self,
            step_id=step_id,
            requires=requires,
            depends_on=depends_on,
            priority=priority,
        )


# ....................... #


def _own_check(identity: AuthnIdentity) -> AuthnContext | None:
    """The check *identity*'s own holder made: none when an agent acts for them, since the human
    at the keyboard did not re-check (``is_delegated`` is a property: an actor is attached)."""

    return None if identity.is_delegated else identity.context
