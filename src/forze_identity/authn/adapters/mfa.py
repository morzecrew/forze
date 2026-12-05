"""The second step of a multi-factor login: tickets, their factors, and enrolment at login."""

from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, nullcontext
from datetime import datetime
from ipaddress import IPv4Address, IPv6Address
from typing import TYPE_CHECKING, Final, NoReturn, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    AuthnResult,
    FactorCredentials,
    KnowledgeFactorPort,
    MfaPending,
    MfaPolicy,
    MfaPort,
    PasswordFactor,
    RecoveryCodeFactor,
    RecoveryCodesPort,
    SecondFactor,
    SourceAttempt,
    TotpEnrolment,
    TotpFactor,
    WebAuthnAssertionCredentials,
    WebAuthnCeremony,
    WebAuthnRegistrationCredentials,
    login_digest,
    principal_digest,
)
from forze.application.integrations.authn import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LoginLockoutGuard,
    SourceLimiter,
    login_backstops,
    mark_familiar,
    pair_lockout_key,
    settle_success,
    source_attempt,
)
from forze.base.exceptions import CoreException, exc
from forze.base.validators import require_bool_flags

from ..domain.models.factors import ReadAuthnChallenge
from ..services import remember_admitted_session
from .challenge_store import AuthnChallengeStore
from .knowledge_factor import verify_knowledge
from .totp import TotpAdapter

if TYPE_CHECKING:
    from .webauthn import WebAuthnAdapter  # fido2, behind the webauthn extra

# ----------------------- #

_AMR: Final[Mapping[SecondFactor, str]] = {
    "totp": "otp",
    "recovery_code": "recovery",
    "password": "pwd",  # nosec B105 - an amr method name, not a secret
}
"""The method each second factor adds to the login's ``amr``; a passkey adds what its check
reports (``hwk`` or ``swk``)."""

_ORDER: Final[tuple[SecondFactor, ...]] = ("totp", "webauthn", "password", "recovery_code")
"""The order a ticket lists its factors in."""

_ENROLLABLE: Final[tuple[SecondFactor, ...]] = ("totp", "webauthn")
"""Factors a principal can enrol while logging in, in the order a ticket lists them."""

_PASSKEY_AMR: Final = frozenset({"hwk", "swk"})

_WRONG_FACTOR_CODES: Final = frozenset(
    {"invalid_credentials", "totp_enrolment_invalid", "webauthn_registration_failed"}
)
"""Refusals of a check that mean a wrong credential: an enrolment of another principal, an
expired one or none at all fails like a wrong code, and so does a passkey registration."""


def _ticket_invalid() -> CoreException:
    return exc.authentication("Invalid or expired login ticket", code="mfa_ticket_invalid")


def _factor_unavailable() -> CoreException:
    return exc.precondition(
        "This factor is not available for this login", code="factor_unavailable"
    )


def _wrong_factor() -> CoreException:
    return exc.authentication("Invalid credentials", code="invalid_credentials")


def _factor_of(credentials: FactorCredentials | WebAuthnRegistrationCredentials) -> SecondFactor:
    if isinstance(credentials, TotpFactor):
        return "totp"

    if isinstance(credentials, RecoveryCodeFactor):
        return "recovery_code"

    if isinstance(credentials, WebAuthnAssertionCredentials | WebAuthnRegistrationCredentials):
        return "webauthn"

    return "password"


def _first_factor(amr: Iterable[str]) -> SecondFactor | None:
    """The family of the factor that began the login, read from its ``amr``."""

    methods = frozenset(amr)

    if "pwd" in methods:
        return "password"

    if methods & _PASSKEY_AMR:
        return "webauthn"

    return None


def _completed(
    amr: Iterable[str], auth_time: datetime | None, added: Iterable[str]
) -> AuthnContext:
    """The context of a login the first factor began and a second, adding *added*, completed.

    The first factor's ``auth_time``: the older check, so neither looks fresher than it is.
    """

    return AuthnContext(amr=frozenset(amr) | frozenset(added) | {"mfa"}, auth_time=auth_time)


def _binding(row: ReadAuthnChallenge) -> str:
    """What a passkey ceremony begun for the ticket *row* is bound to."""

    return f"mfa:{row.id}"


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MfaAdapter(MfaPort):
    """A pending login as an ``mfa_ticket`` challenge row, checked against the route's TOTP,
    passkeys, knowledge factor (the ``password`` factor) and recovery codes.

    The ticket holds the first factor's ``amr`` and ``auth_time``, its lockout key, the factors
    it lists, whether it is an enrolment ticket and the route that issued it. A factor of the
    first factor's family (a password after a password, a passkey after a passkey) is never
    listed, and a passkey that verified its user completes the login alone unless
    ``passkey_uv_satisfies_mfa`` is off. A verification refuses, in this order: a ticket that is
    not live or another route's (``mfa_ticket_invalid``); a factor the ticket does not list or
    the policy no longer offers (``factor_unavailable``, before anything is claimed); a ticket
    whose attempts ran out; a locked key (``login_locked``). It then claims an attempt by a
    revision-checked write, so concurrent guesses never exceed the budget, checks the factor,
    and consumes the row the claim returned. A wrong factor counts on the ticket's key, which is
    the first factor's, so it locks that login too, and on the principal's key, so alternating
    the account's logins buys no extra guesses; a wrong password also counts on the login keys
    of the logins the same secret opens, as a failed login does, or with :attr:`source_limit`
    and a client address on their backstops, which a pass never resets. A password check failing
    with an ``infrastructure`` or ``timeout`` error propagates uncounted; failing with any other
    error but ``authentication``, it is counted as a wrong password, then propagates unchanged.
    Only a completed login resets the first; the principal's key, shared with the re-checks,
    only expires.

    With :attr:`lockout`, :attr:`source_limit` and a client address, :meth:`begin` pairs the
    first factor's key with the address's source, as the login from that address counted it,
    and the ticket counts on that pair in its place: wrong second factors lock that login from
    that source, and the step completing the login resets the pair and marks it familiar.
    Events still carry the first factor's own key. Each verification runs under the source
    limit, before the lockout gate: a source over its limit is refused ``source_limited`` and
    emits ``SOURCE_LIMITED`` with ``details={"stage": "second_factor"}``; a failure counted on
    the lockout keeps its reservation, and anything else gives it back.

    For ``webauthn``, :meth:`challenge` starts a passkey assertion bound to the ticket. On an
    enrolment ticket, it starts a TOTP enrolment or a passkey registration for the ticket's
    principal, and :meth:`verify` confirms the first with its ``enrolment_id`` and first code,
    or stores the passkey. The ticket is consumed before the passkey is stored, so of two
    verifications racing on it, each with a registration of its own, only the one that
    completes the login stores a passkey. The registration, with the ticket's spend, runs in
    the ``registration_tx`` :meth:`verify` is given, which the kit sets to its ``tx_route``
    transaction: a refusal there rolls back the ceremony's consumption and the spend, and on
    Postgres the principal's row lock (:attr:`WebAuthnAdapter.eligibility`) lasts until the
    passkey commits. Without one, a refused registration spends its ceremony, a store failing
    after the spend leaves the ticket spent, and the lock lasts one statement.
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

    webauthn: "WebAuthnAdapter | None" = None
    """The route's passkeys; required when the policy offers ``webauthn``."""

    knowledge: KnowledgeFactorPort | None = None
    """The secret the ``password`` factor checks; required when the policy offers ``password``."""

    lockout: LoginLockoutGuard | None = None
    """Lockout the second factors count on; required unless :attr:`acknowledge_no_lockout`."""

    acknowledge_no_lockout: bool = False
    """Run without a lockout guard, accepting that each ticket's attempts are the only bound
    on guessing a code."""

    events: AuthnEventEmitter | None = None
    """Optional authn event emitter (best-effort; ``None`` disables emission)."""

    source_limit: SourceLimiter | None = None
    """The source limit the logins run under; ``None`` without one. With a client address each
    verification reserves a failure from it, and beside :attr:`lockout` a ticket counts on the
    first factor's pair and a ``password`` factor on the limit's ``login_backstop``."""

    client_address: Callable[[], IPv4Address | IPv6Address | None] = lambda: None
    """Reads the client address of the current call, per ticket and per verification; only
    read with :attr:`source_limit`."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "acknowledge_no_lockout")

        if self.lockout is None and not self.acknowledge_no_lockout:
            raise exc.configuration(
                "A multi-factor login without a lockout guard lets a password holder guess "
                "codes on ticket after ticket: configure a lockout, or pass "
                "acknowledge_no_lockout=True.",
                code="mfa_lockout_missing",
            )

        unwired = [
            factor for factor in _ORDER if factor in self.policy.factors and not self._wired(factor)
        ]

        if unwired:
            raise exc.configuration(
                f"MfaPolicy offers {unwired!r}, but the route wires nothing to check them: add "
                "the route to AuthnDepsModule(totp=..., recovery_codes=..., webauthn=...), and "
                "for 'password' set kernel.password or give the route a knowledge_factors entry.",
                code="mfa_factor_unwired",
            )

    def _wired(self, factor: SecondFactor) -> bool:
        if factor == "totp":
            return self.totp is not None

        if factor == "recovery_code":
            return self.recovery_codes is not None

        if factor == "webauthn":
            return self.webauthn is not None

        return self.knowledge is not None

    # ....................... #

    def _pair(self, lockout_key: str | None) -> str | None:
        """The pair the first factor's login counted *lockout_key* on from this call's address,
        or ``None`` when it counted on the key itself."""

        if lockout_key is None or self.lockout is None or self.source_limit is None:
            return None

        address = self.client_address()

        if address is None:
            return None

        return pair_lockout_key(lockout_key, self.source_limit.source(address))

    async def begin(self, result: AuthnResult, *, lockout_key: str | None) -> MfaPending | None:
        identity = result.identity
        principal_id = identity.principal_id
        key = lockout_key or principal_digest(principal_id)
        pair = self._pair(lockout_key)
        context = identity.context or AuthnContext()
        first = _first_factor(context.amr)

        # Without the first factor's family, the same factor could answer the ticket again.
        if first is None:
            raise exc.internal(
                "The first factor's context names neither a password (pwd) nor a passkey (hwk, "
                "swk), so a second factor cannot be told apart from it"
            )

        # A passkey that verified its user is two factors in one check.
        if first == "webauthn" and "mfa" in context.amr and self.policy.passkey_uv_satisfies_mfa:
            await self._complete(principal_id, key, pair=pair, amr=context.amr)

            return None

        usable = await self._usable(principal_id, first)
        asked = [factor for factor in usable if factor != "recovery_code"]

        # Recovery codes alone stand in for nothing: they never ask.
        if not asked and self.policy.mode == "optional":
            await self._complete(principal_id, key, pair=pair)

            return None

        enrol = not asked
        factors = (
            tuple(f for f in _ENROLLABLE if f in self.policy.factors and f != first)
            if enrol
            else tuple(usable)
        )

        # Only a passkey that did not verify its user, on a route whose passkeys need not, with
        # nothing but another passkey to enrol, gets here: no ticket could complete.
        if not factors:
            raise exc.precondition(
                "This login cannot be completed with the factors this route offers",
                code="mfa_factor_unavailable",
            )

        # Refused here, before a ticket exists, rather than once its factor is spent.
        for factor in factors:
            _completed(context.amr, context.auth_time, {_AMR.get(factor, "hwk")})

        token, row = await self.challenges.issue(
            "mfa_ticket",
            principal_id=principal_id,
            ttl=self.policy.ticket_ttl,
            payload={
                "amr": sorted(context.amr),
                "auth_time": context.auth_time.isoformat() if context.auth_time else None,
                "lockout_key": key,
                **({"pair_key": pair} if pair is not None else {}),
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

    async def _usable(self, principal_id: UUID, first: SecondFactor) -> list[SecondFactor]:
        """The offered factors the principal holds, other than the first factor's family, in
        the order a ticket lists them."""

        offered = self.policy.factors - {first}
        usable: list[SecondFactor] = []

        if "totp" in offered and self.totp is not None and await self.totp.enrolled(principal_id):
            usable.append("totp")

        if (
            "webauthn" in offered
            and self.webauthn is not None
            and await self.webauthn.enrolled(principal_id)
        ):
            usable.append("webauthn")

        if (
            "password" in offered
            and self.knowledge is not None
            and await self.knowledge.enrolled(principal_id)
        ):
            usable.append("password")

        if (
            "recovery_code" in offered
            and self.recovery_codes is not None
            and await self.recovery_codes.remaining(AuthnIdentity(principal_id=principal_id))
        ):
            usable.append("recovery_code")

        return usable

    # ....................... #

    async def challenge(
        self, ticket: str, factor: SecondFactor, *, origin: str | None = None
    ) -> TotpEnrolment | WebAuthnCeremony:
        row = await self._live(ticket)
        await self._admit(row, factor)
        identity = AuthnIdentity(principal_id=self._principal(row))

        if row.payload["enrol"]:
            if factor == "totp" and self.totp is not None:
                return await self.totp.begin_enrolment(identity)

            if factor == "webauthn" and self.webauthn is not None:
                return await self.webauthn.begin_registration(
                    identity, binding=_binding(row), origin=origin
                )

        elif factor == "webauthn" and self.webauthn is not None:
            return await self.webauthn.begin_assertion(
                identity.principal_id, binding=_binding(row), origin=origin
            )

        raise _factor_unavailable()

    # ....................... #

    async def verify(
        self,
        ticket: str,
        credentials: FactorCredentials | WebAuthnRegistrationCredentials,
        *,
        enrolment_id: str | None = None,
        registration_tx: Callable[[], AbstractAsyncContextManager[object]] | None = None,
    ) -> AuthnResult:
        row = await self._live(ticket)
        principal_id = self._principal(row)

        # The source first, so a source over its limit reads no lockout counter.
        async with source_attempt(
            self.source_limit,
            self.client_address,
            self.events,
            principal_id=principal_id,
            login_digest=row.payload["lockout_key"],
            details={"stage": "second_factor"},
        ) as attempt:
            return await self._verify(row, credentials, attempt, enrolment_id, registration_tx)

    async def _verify(
        self,
        row: ReadAuthnChallenge,
        credentials: FactorCredentials | WebAuthnRegistrationCredentials,
        attempt: SourceAttempt,
        enrolment_id: str | None,
        registration_tx: Callable[[], AbstractAsyncContextManager[object]] | None,
    ) -> AuthnResult:
        factor = _factor_of(credentials)
        principal_id = self._principal(row)
        # A password also counts on the logins the same secret opens, as a failed login does:
        # on their keys, or with a source limit and an address on their backstops, which a pass
        # never resets. Each once (_admit): a username equal to the email is one login.
        logins = (
            [login_digest(login) for login in await self.knowledge.logins(principal_id) if login]
            if factor == "password" and self.knowledge is not None
            else []
        )
        backstops = login_backstops(
            self.lockout, self.source_limit, self.client_address, dict.fromkeys(logins)
        )
        also = [] if backstops else logins
        keys = await self._admit(row, factor, also, backstops)
        claimed = await self.challenges.claim_attempt(row, budget=self.policy.ticket_attempts)

        if claimed is None:
            raise _ticket_invalid()

        if isinstance(credentials, PasswordFactor):
            added = await self._check_password(row, credentials.password, keys, attempt, backstops)

        else:
            try:
                added = await self._check(claimed, credentials, enrolment_id, registration_tx)

            except CoreException as error:
                if error.code not in _WRONG_FACTOR_CODES:
                    raise

                await self._refuse(row, keys, factor, attempt)

        # A registration spent the ticket before it stored its passkey (_check).
        if not isinstance(credentials, WebAuthnRegistrationCredentials):
            await self._spend(claimed)

        stamped = claimed.payload["auth_time"]
        context = _completed(
            claimed.payload["amr"], datetime.fromisoformat(stamped) if stamped else None, added
        )
        await self._complete(
            principal_id,
            row.payload["lockout_key"],
            pair=row.payload.get("pair_key"),
            amr=context.amr,
            also=also,
        )
        # The request now authenticates with the ticket's factors, not with any token before.
        remember_admitted_session(None)

        return AuthnResult(identity=AuthnIdentity(principal_id=principal_id, context=context))

    async def _check(
        self,
        row: ReadAuthnChallenge,
        credentials: FactorCredentials | WebAuthnRegistrationCredentials,
        enrolment_id: str | None,
        registration_tx: Callable[[], AbstractAsyncContextManager[object]] | None = None,
    ) -> frozenset[str]:
        """Check a factor other than the password for the ticket's principal.

        :returns: The methods it adds to the login's ``amr``.
        """

        principal_id = self._principal(row)
        enrol: bool = row.payload["enrol"]

        if isinstance(credentials, TotpFactor) and self.totp is not None:
            if enrol:
                # Refuses an enrolment of another principal, an expired or a used one; the
                # ticket's keys count a failure, the principal's among them.
                await self.totp.complete_enrolment(
                    principal_id, enrolment_id or "", credentials.code
                )

            else:
                await self.totp.verify_totp(principal_id, credentials.code)

            return frozenset({_AMR["totp"]})

        if isinstance(credentials, RecoveryCodeFactor) and self.recovery_codes is not None:
            await self.recovery_codes.consume(principal_id, credentials.code)

            return frozenset({_AMR["recovery_code"]})

        if isinstance(credentials, WebAuthnAssertionCredentials) and self.webauthn is not None:
            # An enrolment ticket registers a passkey; an assertion answers nothing there.
            if enrol:
                raise _wrong_factor()

            assertion = await self.webauthn.verify_assertion(
                principal_id, credentials, binding=_binding(row)
            )

            return frozenset(assertion.context.amr if assertion.context is not None else ())

        if isinstance(credentials, WebAuthnRegistrationCredentials) and self.webauthn is not None:
            if not enrol:
                raise _wrong_factor()

            # The ceremony's consumption, the principal's row lock, the ticket's spend and the
            # passkey commit together; a refusal rolls them back and is counted after (verify).
            async with (registration_tx or nullcontext)():
                info = await self.webauthn.finish_registration(
                    AuthnIdentity(principal_id=principal_id),
                    credentials,
                    binding=_binding(row),
                    # Spent before the passkey is stored: of two verifications racing on the
                    # ticket, only the one that completes the login stores its passkey.
                    before_store=lambda: self._spend(row),
                )

            return frozenset({"swk" if info.backup_eligible else "hwk"})

        # Admission lets through only a listed factor the policy offers, which construction
        # requires a check for.
        raise exc.internal("No check is wired for this second factor")

    async def _check_password(
        self,
        row: ReadAuthnChallenge,
        password: str,
        keys: list[str],
        attempt: SourceAttempt,
        backstops: Sequence[tuple[LoginLockoutGuard, str]] = (),
    ) -> frozenset[str]:
        """Check *password* with the knowledge factor; a wrong one is refused on *keys* and
        *backstops*.

        :returns: The methods it adds to the login's ``amr``.
        """

        # Admission lets through only a factor the policy offers, which construction requires
        # a check for.
        if self.knowledge is None:  # pragma: no cover
            raise exc.internal("No check is wired for this second factor")

        verified = await verify_knowledge(
            self.knowledge,
            self._principal(row),
            password,
            count=lambda: self._count(row, keys, "password", attempt, backstops),
        )

        if not verified:
            await self._refuse(row, keys, "password", attempt, backstops)

        return frozenset({_AMR["password"]})

    # ....................... #

    async def _live(self, ticket: str) -> ReadAuthnChallenge:
        row = await self.challenges.find_live("mfa_ticket", ticket)

        # Every route's tickets share one table: another route's would escape this policy.
        if row is None or row.principal_id is None or row.payload.get("route") != self.route:
            raise _ticket_invalid()

        return row

    async def _spend(self, row: ReadAuthnChallenge) -> None:
        """Consume the ticket *row*, the row its claim returned, whose revision is current.

        :raises CoreException: ``mfa_ticket_invalid`` when a concurrent verification spent the
            ticket, or claimed an attempt on it, first.
        """

        if await self.challenges.consume(row) is None:
            raise _ticket_invalid()

    @staticmethod
    def _principal(row: ReadAuthnChallenge) -> UUID:
        if row.principal_id is None:  # pragma: no cover - a ticket is issued for a principal
            raise _ticket_invalid()

        return row.principal_id

    async def _admit(
        self,
        row: ReadAuthnChallenge,
        factor: SecondFactor,
        also: Iterable[str] = (),
        backstops: Sequence[tuple[LoginLockoutGuard, str]] = (),
    ) -> list[str]:
        """Refuse what needs no attempt: an unlisted or no longer offered factor, a ticket out
        of attempts, a locked key.

        :param also: Further keys the factor counts on: a password's login keys.
        :param backstops: Keys checked with a guard of their own: a password's login
            backstops, in place of *also*.
        :returns: The ticket's lockout keys: the first factor's, or its pair, then the
            principal's, which every login of the account shares, so starting tickets under the
            username and the email in turn buys no extra guesses; then *also*.
        """

        if factor not in row.payload["factors"] or factor not in self.policy.factors:
            raise _factor_unavailable()

        if row.attempts >= self.policy.ticket_attempts:
            raise _ticket_invalid()

        first: str = row.payload["lockout_key"]
        counted: str = row.payload.get("pair_key") or first
        keys = list(dict.fromkeys([counted, principal_digest(self._principal(row)), *also]))

        if self.lockout is None:
            return keys

        ends = [until for k in keys if (until := await self.lockout.locked_until(k)) is not None]
        ends += [
            until for guard, k in backstops if (until := await guard.locked_until(k)) is not None
        ]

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

    async def _count(
        self,
        row: ReadAuthnChallenge,
        keys: list[str],
        factor: SecondFactor,
        attempt: SourceAttempt,
        backstops: Sequence[tuple[LoginLockoutGuard, str]] = (),
    ) -> None:
        """Count a failed check on every key of *keys* and of *backstops*, keep the source's
        reservation, and emit ``LOGIN_FAILED`` with the first factor's key."""

        attempt.fail()

        if self.lockout is not None:
            for k in keys:
                await self.lockout.record_failure(k)

        for guard, k in backstops:
            await guard.record_failure(k)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_FAILED,
                principal_id=row.principal_id,
                login_digest=row.payload["lockout_key"],
                details={"stage": "second_factor", "factor": factor},
            )

    async def _refuse(
        self,
        row: ReadAuthnChallenge,
        keys: list[str],
        factor: SecondFactor,
        attempt: SourceAttempt,
        backstops: Sequence[tuple[LoginLockoutGuard, str]] = (),
    ) -> NoReturn:
        await self._count(row, keys, factor, attempt, backstops)

        raise _wrong_factor()

    async def _complete(
        self,
        principal_id: UUID,
        key: str,
        *,
        pair: str | None = None,
        amr: frozenset[str] | None = None,
        also: Iterable[str] = (),
    ) -> None:
        """Reset the first factor's key *key*, or its *pair* when the ticket counted on one, and
        the keys of *also*, mark the pair familiar, and emit the login's one
        ``LOGIN_SUCCEEDED`` with *key*.

        The principal's key is shared with the re-checks and only expires with its window, even
        when it is the first factor's, as for a first factor with no login string. In ``verify``
        this runs after the ticket and the factor are spent, so an outage of the lockout's
        counter is logged and the login completes (:func:`settle_success`).
        """

        if self.lockout is not None:
            async with settle_success("second_factor"):
                for k in dict.fromkeys([pair or key, *also]):
                    if k != principal_digest(principal_id):
                        await self.lockout.record_success(k)

                if pair is not None and self.source_limit is not None:
                    await mark_familiar(
                        self.lockout.counter, pair, self.source_limit.config.familiar_for
                    )

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_SUCCEEDED,
                principal_id=principal_id,
                login_digest=key,
                details={"amr": ",".join(sorted(amr))} if amr is not None else None,
            )
