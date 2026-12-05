from collections.abc import Callable, Sequence
from ipaddress import IPv4Address, IPv6Address
from typing import TYPE_CHECKING, NoReturn, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    FactorCredentials,
    KnowledgeFactorPort,
    PasswordFactor,
    ReauthenticationPort,
    RecoveryCodeFactor,
    SourceAttempt,
    TotpFactor,
    TotpVerifierPort,
    WebAuthnAssertionCredentials,
    WebAuthnCeremony,
    login_digest,
    principal_digest,
)
from forze.application.integrations.authn import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LoginLockoutGuard,
    SourceLimiter,
    login_backstops,
    source_attempt,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow
from forze.base.validators import require_bool_flags

from .knowledge_factor import verify_knowledge

if TYPE_CHECKING:
    from .webauthn import WebAuthnAdapter  # fido2, behind the webauthn extra

# ----------------------- #


def _binding(session_id: str | None) -> str:
    """What a passkey re-check begun for the session *session_id* is bound to."""

    return f"reauthenticate:{session_id}"


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ReauthenticationAdapter(ReauthenticationPort):
    """Check an authenticated principal's password, TOTP code or passkey again, for step-up.

    Every check counts on one lockout key per principal (:func:`principal_digest`), which no
    login string shares. A password check, which :attr:`knowledge` answers, also counts on the
    login keys of every login the same secret opens (:meth:`KnowledgeFactorPort.logins`), so a
    valid session gets no password guesses beyond what logging in already allows; with
    :attr:`source_limit` and a client address, on their backstops instead
    (:func:`~forze.application.integrations.authn.login_backstops`), which a pass never resets.
    Any locked key raises the login's ``throttled`` error, retrying at the latest end, before
    the factor is read. A wrong password records a failure on every key, emits ``LOGIN_FAILED``
    and raises the uniform ``invalid_credentials``; so does a wrong, replayed or unenrolled TOTP
    code, or any code without :attr:`totp`; and a recovery code, which is never a re-check
    factor, counted on the principal key alone. A password check failing with an
    ``infrastructure`` or ``timeout`` error propagates uncounted; failing with any other error
    but ``authentication``, it is counted as a wrong password, then propagates unchanged. A
    right password resets the login keys (the principal key, shared with the other factors, only
    expires with its window), emits ``REAUTHENTICATED`` and returns ``amr={"pwd"}`` stamped now;
    a right code returns ``amr={"otp"}``. A passkey answers a ceremony
    :meth:`begin_reauthentication` bound to the session, counts on the principal key alone, and
    returns ``hwk`` or ``swk``, with ``mfa`` when it verified its user. The methods are
    replaced, not merged, since one ``auth_time`` cannot say which of several methods was
    recent.

    Every check runs under :attr:`source_limit`, before its lockout gate: a source over its
    limit is refused ``source_limited`` and emits ``SOURCE_LIMITED`` with
    ``details={"stage": "reauthenticate"}``. A failure counted on the lockout keeps its
    reservation, and anything else gives it back.
    """

    knowledge: KnowledgeFactorPort
    """The secret a password re-check checks, such as :class:`PasswordAccountKnowledgeFactor`."""

    lockout: LoginLockoutGuard | None = None
    """Lockout guard the checks count on; required unless :attr:`acknowledge_no_lockout`."""

    acknowledge_no_lockout: bool = False
    """Run without a lockout guard, accepting that a stolen session can then guess the password
    here at hashing speed."""

    events: AuthnEventEmitter | None = None
    """Optional authn event emitter (best-effort; ``None`` disables emission)."""

    totp: TotpVerifierPort | None = None
    """The route's TOTP, for a code re-check; ``None`` refuses every code."""

    webauthn: "WebAuthnAdapter | None" = None
    """The route's passkeys, for a passkey re-check; ``None`` refuses every passkey."""

    source_limit: SourceLimiter | None = None
    """The source limit the password login runs under; ``None`` without one. With a client
    address each re-check reserves a failure from it, and beside :attr:`lockout` a password
    counts on the limit's ``login_backstop``."""

    client_address: Callable[[], IPv4Address | IPv6Address | None] = lambda: None
    """Reads the client address of the current call, per re-check; only read with
    :attr:`source_limit`."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "acknowledge_no_lockout")

        if self.lockout is None and not self.acknowledge_no_lockout:
            raise exc.configuration(
                "Reauthentication without a lockout guard lets a stolen session guess the "
                "password unthrottled: configure a lockout, or pass "
                "acknowledge_no_lockout=True.",
                code="reauthentication_lockout_missing",
            )

    # ....................... #

    async def reauthenticate(
        self,
        identity: AuthnIdentity,
        credentials: FactorCredentials,
    ) -> AuthnContext:
        principal_id = identity.principal_id
        session_id = identity.context.session_id if identity.context is not None else None

        # The source first, so a source over its limit reads no lockout counter.
        async with source_attempt(
            self.source_limit,
            self.client_address,
            self.events,
            principal_id=principal_id,
            login_digest=principal_digest(principal_id),
            details={"stage": "reauthenticate"},
        ) as attempt:
            if isinstance(credentials, TotpFactor):
                return await self._recheck_totp(principal_id, credentials.code, session_id, attempt)

            if isinstance(credentials, WebAuthnAssertionCredentials):
                return await self._recheck_passkey(principal_id, credentials, session_id, attempt)

            if isinstance(credentials, RecoveryCodeFactor):
                # Codes replace a lost device at login; spending them on re-checks would empty
                # the set.
                digests = [principal_digest(principal_id)]
                await self._refuse_if_locked(principal_id, digests)
                await self._refuse(principal_id, digests, "recovery_code", attempt)

            return await self._recheck_password(principal_id, credentials, session_id, attempt)

    async def begin_reauthentication(
        self, identity: AuthnIdentity, *, origin: str | None = None
    ) -> WebAuthnCeremony:
        if self.webauthn is None:
            raise exc.precondition(
                "This factor is not available for this login", code="factor_unavailable"
            )

        session_id = identity.context.session_id if identity.context is not None else None

        # The ceremony is bound to the session it rotates; without one it would bind to none.
        if session_id is None:
            raise exc.authorization(
                "This credential has no session to reauthenticate",
                code="reauthentication_unavailable",
            )

        return await self.webauthn.begin_assertion(
            identity.principal_id, binding=_binding(session_id), origin=origin
        )

    # ....................... #

    async def _refuse_if_locked(
        self,
        principal_id: UUID,
        digests: list[str],
        backstops: Sequence[tuple[LoginLockoutGuard, str]] = (),
    ) -> None:
        """Raise the login's ``throttled`` error while any of *digests*, or of *backstops*
        under its guard, is locked."""

        if self.lockout is None:
            return

        ends = [until for d in digests if (until := await self.lockout.locked_until(d)) is not None]
        ends += [
            until for guard, k in backstops if (until := await guard.locked_until(k)) is not None
        ]

        if not ends:
            return

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_LOCKED,
                principal_id=principal_id,
                login_digest=principal_digest(principal_id),
                details={"stage": "reauthenticate"},
            )

        raise exc.throttled(
            LOCKED_LOGIN_MSG, code=LOCKED_LOGIN_CODE, details={"retry_at": max(ends)}
        )

    async def _count(
        self,
        principal_id: UUID,
        digests: list[str],
        factor: str,
        attempt: SourceAttempt,
        backstops: Sequence[tuple[LoginLockoutGuard, str]] = (),
    ) -> None:
        """Count a failed check on every key of *digests* and of *backstops*, keep the source's
        reservation, and emit ``LOGIN_FAILED``."""

        attempt.fail()

        if self.lockout is not None:
            for d in digests:
                await self.lockout.record_failure(d)

        for guard, k in backstops:
            await guard.record_failure(k)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_FAILED,
                principal_id=principal_id,
                login_digest=principal_digest(principal_id),
                details={"stage": "reauthenticate", "factor": factor},
            )

    async def _refuse(
        self,
        principal_id: UUID,
        digests: list[str],
        factor: str,
        attempt: SourceAttempt,
        backstops: Sequence[tuple[LoginLockoutGuard, str]] = (),
    ) -> NoReturn:
        """Count a failed check as :meth:`_count` does, and raise ``invalid_credentials``."""

        await self._count(principal_id, digests, factor, attempt, backstops)

        raise exc.authentication("Invalid credentials", code="invalid_credentials")

    async def _recheck_totp(
        self, principal_id: UUID, code: str, session_id: str | None, attempt: SourceAttempt
    ) -> AuthnContext:
        # The code's own key is the principal's: TOTP has no login string to share.
        digests = [principal_digest(principal_id)]
        await self._refuse_if_locked(principal_id, digests)

        if self.totp is None:
            await self._refuse(principal_id, digests, "totp", attempt)

        try:
            await self.totp.verify_totp(principal_id, code)

        except CoreException as error:
            if error.code != "invalid_credentials":
                raise

            await self._refuse(principal_id, digests, "totp", attempt)

        # When the code matched: the event takes time of its own.
        now = utcnow()

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.REAUTHENTICATED,
                principal_id=principal_id,
                details={"factor": "totp"},
            )

        return AuthnContext(amr=frozenset({"otp"}), auth_time=now, session_id=session_id)

    async def _recheck_passkey(
        self,
        principal_id: UUID,
        credentials: WebAuthnAssertionCredentials,
        session_id: str | None,
        attempt: SourceAttempt,
    ) -> AuthnContext:
        # A passkey has no login string either: its re-checks count on the principal's key.
        digests = [principal_digest(principal_id)]
        await self._refuse_if_locked(principal_id, digests)

        if self.webauthn is None:
            await self._refuse(principal_id, digests, "webauthn", attempt)

        try:
            assertion = await self.webauthn.verify_assertion(
                principal_id, credentials, binding=_binding(session_id)
            )

        except CoreException as error:
            if error.code != "invalid_credentials":
                raise

            await self._refuse(principal_id, digests, "webauthn", attempt)

        now = utcnow()

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.REAUTHENTICATED,
                principal_id=principal_id,
                details={"factor": "webauthn"},
            )

        amr = assertion.context.amr if assertion.context is not None else frozenset()

        return AuthnContext(amr=amr, auth_time=now, session_id=session_id)

    async def _recheck_password(
        self,
        principal_id: UUID,
        credentials: PasswordFactor,
        session_id: str | None,
        attempt: SourceAttempt,
    ) -> AuthnContext:
        digest = principal_digest(principal_id)
        logins = [
            login_digest(login) for login in await self.knowledge.logins(principal_id) if login
        ]

        # The principal's key, and the login keys of every login the same secret opens, or with
        # a source limit and an address their backstops, where a login from this call counts the
        # login alone. Each key once: a username equal to the email up to case is one login, and
        # charging it twice would lock it at half the threshold.
        backstops = login_backstops(
            self.lockout, self.source_limit, self.client_address, dict.fromkeys(logins)
        )
        digests = list(dict.fromkeys([digest, *([] if backstops else logins)]))

        await self._refuse_if_locked(principal_id, digests, backstops)

        verified = await verify_knowledge(
            self.knowledge,
            principal_id,
            credentials.password,
            count=lambda: self._count(principal_id, digests, "password", attempt, backstops),
        )

        if not verified:
            await self._refuse(principal_id, digests, "password", attempt, backstops)

        # When the password matched: the resets and the event below take time of their own.
        now = utcnow()

        # A success resets the password's own login keys, never their backstops. The principal
        # key is shared with the other factors and only expires with its window, so a right
        # password never clears another factor's guessing run.
        if self.lockout is not None:
            for d in digests:
                if d != digest:
                    await self.lockout.record_success(d)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.REAUTHENTICATED,
                principal_id=principal_id,
                details={"factor": "password"},
            )

        return AuthnContext(
            amr=frozenset({"pwd"}),
            auth_time=now,
            session_id=session_id,
        )
