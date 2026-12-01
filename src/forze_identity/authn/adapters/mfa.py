"""The second step of a multi-factor login: tickets, their factors, and enrolment at login."""

from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Final, NoReturn, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    AuthnResult,
    FactorCredentials,
    MfaPending,
    MfaPolicy,
    MfaPort,
    RecoveryCodeFactor,
    RecoveryCodesPort,
    SecondFactor,
    TotpEnrolment,
    TotpFactor,
    principal_digest,
)
from forze.application.integrations.authn import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LoginLockoutGuard,
)
from forze.base.exceptions import CoreException, exc

from ..domain.models.factors import ReadAuthnChallenge
from ..services import remember_admitted_session
from .challenge_store import AuthnChallengeStore
from .totp import TotpAdapter

# ----------------------- #

_AMR: Final[Mapping[SecondFactor, str]] = {
    "totp": "otp",
    "recovery_code": "recovery",
    "password": "pwd",  # nosec B105 - an amr method name, not a secret
}
"""The method each second factor adds to the login's ``amr``."""

_ENROLLABLE: Final[tuple[SecondFactor, ...]] = ("totp",)
"""Factors a principal can enrol while logging in, in the order a ticket lists them."""

_WRONG_FACTOR_CODES: Final = frozenset({"invalid_credentials", "totp_enrolment_invalid"})
"""Refusals of a check that mean a wrong credential: an enrolment of another principal, an
expired one or none at all fails like a wrong code."""


def _ticket_invalid() -> CoreException:
    return exc.authentication("Invalid or expired login ticket", code="mfa_ticket_invalid")


def _factor_unavailable() -> CoreException:
    return exc.precondition(
        "This factor is not available for this login", code="factor_unavailable"
    )


def _factor_of(credentials: FactorCredentials) -> SecondFactor:
    if isinstance(credentials, TotpFactor):
        return "totp"

    if isinstance(credentials, RecoveryCodeFactor):
        return "recovery_code"

    return "password"


def _completed(
    amr: Iterable[str], auth_time: datetime | None, factor: SecondFactor
) -> AuthnContext:
    """The context of a login the first factor began and *factor* completed.

    The first factor's ``auth_time``: the older check, so neither looks fresher than it is.
    """

    return AuthnContext(amr=frozenset(amr) | {_AMR[factor], "mfa"}, auth_time=auth_time)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MfaAdapter(MfaPort):
    """A pending login as an ``mfa_ticket`` challenge row, checked against the route's TOTP and
    recovery codes.

    The ticket holds the first factor's ``amr`` and ``auth_time``, its lockout key, the factors
    it lists, whether it is an enrolment ticket and the route that issued it. A verification
    refuses, in this order: a ticket that is not live or another route's
    (``mfa_ticket_invalid``); a factor the ticket does not list or the
    policy no longer offers (``factor_unavailable``, before anything is claimed); a ticket whose
    attempts ran out; a locked key (``login_locked``). It then claims an attempt by a
    revision-checked write, so concurrent guesses never exceed the budget, checks the factor,
    and consumes the row the claim returned. A wrong factor counts on the ticket's key, which
    is the first factor's, so it locks the password login too, and on the principal's key, so
    alternating the account's logins buys no extra guesses. Only a completed login resets the
    first; the principal's key, shared with the re-checks, only expires.

    On an enrolment ticket, :meth:`challenge` starts a TOTP enrolment for the ticket's
    principal, and :meth:`verify` confirms it with its ``enrolment_id`` and first code.
    """

    route: str
    """The authn route the adapter serves: it issues tickets for it and completes only them."""

    policy: MfaPolicy
    """The route's policy: its mode, offered factors and ticket."""

    challenges: AuthnChallengeStore
    """Where tickets live."""

    totp: TotpAdapter | None = None
    """The route's TOTP; required when the policy offers ``totp``."""

    recovery_codes: RecoveryCodesPort | None = None
    """The route's recovery codes; required when the policy offers ``recovery_code``."""

    lockout: LoginLockoutGuard | None = None
    """Lockout the second factors count on; required unless :attr:`acknowledge_no_lockout`."""

    acknowledge_no_lockout: bool = False
    """Run without a lockout guard, accepting that each ticket's attempts are the only bound
    on guessing a code."""

    events: AuthnEventEmitter | None = None
    """Optional authn event emitter (best-effort; ``None`` disables emission)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.lockout is None and not self.acknowledge_no_lockout:
            raise exc.configuration(
                "A multi-factor login without a lockout guard lets a password holder guess "
                "codes on ticket after ticket: configure a lockout, or pass "
                "acknowledge_no_lockout=True.",
                code="mfa_lockout_missing",
            )

        ports: tuple[tuple[SecondFactor, object], ...] = (
            ("totp", self.totp),
            ("recovery_code", self.recovery_codes),
        )
        unwired = [
            factor for factor, port in ports if factor in self.policy.factors and port is None
        ]

        if unwired:
            raise exc.configuration(
                f"MfaPolicy offers {unwired!r}, but the route wires nothing to check them: add "
                "the route to AuthnDepsModule(totp=..., recovery_codes=...).",
                code="mfa_factor_unwired",
            )

    # ....................... #

    async def begin(self, result: AuthnResult, *, lockout_key: str | None) -> MfaPending | None:
        identity = result.identity
        principal_id = identity.principal_id
        key = lockout_key or principal_digest(principal_id)
        usable = await self._usable(principal_id)
        asked = [factor for factor in usable if factor != "recovery_code"]

        # Recovery codes alone stand in for nothing: they never ask.
        if not asked and self.policy.mode == "optional":
            await self._complete(principal_id, key)

            return None

        enrol = not asked
        factors = (
            tuple(f for f in _ENROLLABLE if f in self.policy.factors) if enrol else tuple(usable)
        )
        context = identity.context or AuthnContext()

        # Refused here, before a ticket exists, rather than once its factor is spent.
        for factor in factors:
            _completed(context.amr, context.auth_time, factor)

        token, row = await self.challenges.issue(
            "mfa_ticket",
            principal_id=principal_id,
            ttl=self.policy.ticket_ttl,
            payload={
                "amr": sorted(context.amr),
                "auth_time": context.auth_time.isoformat() if context.auth_time else None,
                "lockout_key": key,
                "factors": list(factors),
                "enrol": enrol,
                "route": self.route,
            },
        )

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.SECOND_FACTOR_REQUIRED,
                principal_id=principal_id,
                login_digest=key,
                details={"factors": ",".join(factors), "enrol": str(enrol).lower()},
            )

        return MfaPending(
            ticket=token,
            factors=factors,
            enrolment_required=enrol,
            expires_at=row.expires_at,
        )

    async def _usable(self, principal_id: UUID) -> list[SecondFactor]:
        """The offered factors the principal holds, in the order a ticket lists them.

        ``password`` is the first factor's family as long as a login starts with a password,
        so it is never one of them.
        """

        offered = self.policy.factors
        usable: list[SecondFactor] = []

        if "totp" in offered and self.totp is not None and await self.totp.enrolled(principal_id):
            usable.append("totp")

        if (
            "recovery_code" in offered
            and self.recovery_codes is not None
            and await self.recovery_codes.remaining(AuthnIdentity(principal_id=principal_id))
        ):
            usable.append("recovery_code")

        return usable

    # ....................... #

    async def challenge(self, ticket: str, factor: SecondFactor) -> TotpEnrolment:
        row = await self._live(ticket)
        await self._admit(row, factor)

        if not row.payload["enrol"] or factor != "totp" or self.totp is None:
            raise _factor_unavailable()

        return await self.totp.begin_enrolment(AuthnIdentity(principal_id=self._principal(row)))

    # ....................... #

    async def verify(
        self,
        ticket: str,
        credentials: FactorCredentials,
        *,
        enrolment_id: str | None = None,
    ) -> AuthnResult:
        row = await self._live(ticket)
        factor = _factor_of(credentials)
        keys = await self._admit(row, factor)
        key = keys[0]
        claimed = await self.challenges.claim_attempt(row, budget=self.policy.ticket_attempts)

        if claimed is None:
            raise _ticket_invalid()

        principal_id = self._principal(claimed)

        try:
            await self._check(claimed, credentials, enrolment_id)

        except CoreException as error:
            if error.code not in _WRONG_FACTOR_CODES:
                raise

            await self._refuse(principal_id, keys, factor)

        # The claimed row, whose revision is current: the one read first is stale by now.
        if await self.challenges.consume(claimed) is None:
            raise _ticket_invalid()

        stamped = claimed.payload["auth_time"]
        context = _completed(
            claimed.payload["amr"], datetime.fromisoformat(stamped) if stamped else None, factor
        )
        await self._complete(principal_id, key, amr=context.amr)
        # The request now authenticates with the ticket's factors, not with any token before.
        remember_admitted_session(None)

        return AuthnResult(identity=AuthnIdentity(principal_id=principal_id, context=context))

    async def _check(
        self,
        row: ReadAuthnChallenge,
        credentials: FactorCredentials,
        enrolment_id: str | None,
    ) -> None:
        principal_id = self._principal(row)

        if isinstance(credentials, TotpFactor) and self.totp is not None:
            if row.payload["enrol"]:
                # Refuses an enrolment of another principal, an expired or a used one; the
                # ticket's keys count a failure, the principal's among them.
                await self.totp.complete_enrolment(
                    principal_id, enrolment_id or "", credentials.code
                )

            else:
                await self.totp.verify_totp(principal_id, credentials.code)

            return

        if isinstance(credentials, RecoveryCodeFactor) and self.recovery_codes is not None:
            await self.recovery_codes.consume(principal_id, credentials.code)

            return

        # Admission lets through only a listed factor the policy offers, which construction
        # requires a check for; a password is never listed while it is the first factor.
        raise exc.internal("No check is wired for this second factor")

    # ....................... #

    async def _live(self, ticket: str) -> ReadAuthnChallenge:
        row = await self.challenges.find_live("mfa_ticket", ticket)

        # Every route's tickets share one table: another route's would escape this policy.
        if row is None or row.principal_id is None or row.payload.get("route") != self.route:
            raise _ticket_invalid()

        return row

    @staticmethod
    def _principal(row: ReadAuthnChallenge) -> UUID:
        if row.principal_id is None:  # pragma: no cover - a ticket is issued for a principal
            raise _ticket_invalid()

        return row.principal_id

    async def _admit(self, row: ReadAuthnChallenge, factor: SecondFactor) -> list[str]:
        """Refuse what needs no attempt: an unlisted or no longer offered factor, a ticket out
        of attempts, a locked key.

        :returns: The ticket's lockout keys: the first factor's, then the principal's, which
            every login of the account shares, so starting tickets under the username and the
            email in turn buys no extra guesses.
        """

        if factor not in row.payload["factors"] or factor not in self.policy.factors:
            raise _factor_unavailable()

        if row.attempts >= self.policy.ticket_attempts:
            raise _ticket_invalid()

        first: str = row.payload["lockout_key"]
        keys = list(dict.fromkeys([first, principal_digest(self._principal(row))]))

        if self.lockout is None:
            return keys

        ends = [until for k in keys if (until := await self.lockout.locked_until(k)) is not None]

        if ends:
            if self.events is not None:
                await self.events.emit(
                    AuthnEventKind.LOGIN_LOCKED,
                    principal_id=row.principal_id,
                    login_digest=first,
                    details={"stage": "second_factor"},
                )

            raise exc.throttled(
                LOCKED_LOGIN_MSG, code=LOCKED_LOGIN_CODE, details={"retry_at": max(ends)}
            )

        return keys

    async def _refuse(self, principal_id: UUID, keys: list[str], factor: SecondFactor) -> NoReturn:
        if self.lockout is not None:
            for k in keys:
                await self.lockout.record_failure(k)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_FAILED,
                principal_id=principal_id,
                login_digest=keys[0],
                details={"stage": "second_factor", "factor": factor},
            )

        raise exc.authentication("Invalid credentials", code="invalid_credentials")

    async def _complete(
        self,
        principal_id: UUID,
        key: str,
        *,
        amr: frozenset[str] | None = None,
    ) -> None:
        """Reset the first factor's key and emit the login's one ``LOGIN_SUCCEEDED``.

        The principal's key is shared with the re-checks and only expires with its window, even
        when it is the first factor's, as for a first factor with no login string.
        """

        if self.lockout is not None and key != principal_digest(principal_id):
            await self.lockout.record_success(key)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_SUCCEEDED,
                principal_id=principal_id,
                login_digest=key,
                details={"amr": ",".join(sorted(amr))} if amr is not None else None,
            )
