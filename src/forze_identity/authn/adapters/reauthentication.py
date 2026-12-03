from typing import TYPE_CHECKING, NoReturn, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    FactorCredentials,
    PasswordFactor,
    ReauthenticationPort,
    RecoveryCodeFactor,
    TotpFactor,
    TotpVerifierPort,
    WebAuthnAssertionCredentials,
    WebAuthnCeremony,
    login_digest,
    principal_digest,
)
from forze.application.contracts.document import DocumentQueryPort
from forze.application.integrations.authn import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LoginLockoutGuard,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.account import ReadPasswordAccount
from ..services import PasswordService
from ._utils import find_password_account_by_principal_id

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
    login string shares. A password check also counts on the login keys of every login the
    active password account accepts (its username and email), so a valid session gets no
    password guesses beyond what logging in already allows. Any locked key raises the login's
    ``throttled`` error, retrying at the latest end, before the factor is read. A wrong
    password, or a principal with no active password account (checked against the timing dummy
    hash, as an unknown login is, and counted on the principal key alone), records a failure on
    every key, emits ``LOGIN_FAILED`` and raises the uniform ``invalid_credentials``; so does a
    wrong, replayed or unenrolled TOTP code, or any code without :attr:`totp`; and a recovery
    code, which is never a re-check factor, counted on the principal key alone. A right password
    resets the login keys (the principal key, shared with the other factors, only expires with
    its window), emits ``REAUTHENTICATED`` and returns ``amr={"pwd"}`` stamped now; a right
    code returns ``amr={"otp"}``. A passkey answers a ceremony :meth:`begin_reauthentication`
    bound to the session, counts on the principal key alone, and returns ``hwk`` or ``swk``,
    with ``mfa`` when it verified its user. The methods are replaced, not merged, since one
    ``auth_time`` cannot say which of several methods was recent.
    """

    password_svc: PasswordService
    """Password service."""

    pa_qry: DocumentQueryPort[ReadPasswordAccount]
    """Password account query port."""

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

    # ....................... #

    def __attrs_post_init__(self) -> None:
        forbid_cache_and_history(self.pa_qry.spec, label="Password account")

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

        if isinstance(credentials, TotpFactor):
            return await self._recheck_totp(principal_id, credentials.code, session_id)

        if isinstance(credentials, WebAuthnAssertionCredentials):
            return await self._recheck_passkey(principal_id, credentials, session_id)

        if isinstance(credentials, RecoveryCodeFactor):
            # Codes replace a lost device at login; spending them on re-checks would empty
            # the set.
            digests = [principal_digest(principal_id)]
            await self._refuse_if_locked(principal_id, digests)
            await self._refuse(principal_id, digests, "recovery_code")

        return await self._recheck_password(principal_id, credentials, session_id)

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

    async def _refuse_if_locked(self, principal_id: UUID, digests: list[str]) -> None:
        """Raise the login's ``throttled`` error while any of *digests* is locked."""

        if self.lockout is None:
            return

        ends = [until for d in digests if (until := await self.lockout.locked_until(d)) is not None]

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

    async def _refuse(self, principal_id: UUID, digests: list[str], factor: str) -> NoReturn:
        """Count a failed check on every key of *digests* and raise ``invalid_credentials``."""

        if self.lockout is not None:
            for d in digests:
                await self.lockout.record_failure(d)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_FAILED,
                principal_id=principal_id,
                login_digest=principal_digest(principal_id),
                details={"stage": "reauthenticate", "factor": factor},
            )

        raise exc.authentication("Invalid credentials", code="invalid_credentials")

    async def _recheck_totp(
        self, principal_id: UUID, code: str, session_id: str | None
    ) -> AuthnContext:
        # The code's own key is the principal's: TOTP has no login string to share.
        digests = [principal_digest(principal_id)]
        await self._refuse_if_locked(principal_id, digests)

        if self.totp is None:
            await self._refuse(principal_id, digests, "totp")

        try:
            await self.totp.verify_totp(principal_id, code)

        except CoreException as error:
            if error.code != "invalid_credentials":
                raise

            await self._refuse(principal_id, digests, "totp")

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
    ) -> AuthnContext:
        # A passkey has no login string either: its re-checks count on the principal's key.
        digests = [principal_digest(principal_id)]
        await self._refuse_if_locked(principal_id, digests)

        if self.webauthn is None:
            await self._refuse(principal_id, digests, "webauthn")

        try:
            assertion = await self.webauthn.verify_assertion(
                principal_id, credentials, binding=_binding(session_id)
            )

        except CoreException as error:
            if error.code != "invalid_credentials":
                raise

            await self._refuse(principal_id, digests, "webauthn")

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
        self, principal_id: UUID, credentials: PasswordFactor, session_id: str | None
    ) -> AuthnContext:
        digest = principal_digest(principal_id)
        account = await find_password_account_by_principal_id(self.pa_qry, principal_id)
        active = account is not None and account.is_active

        # The principal's key, and the login keys of every login the account accepts: an
        # inactive account accepts none. Each key once: a username equal to the email up to
        # case is one login, and charging it twice would lock it at half the threshold.
        logins = (account.username, account.email) if account is not None and active else ()
        digests = list(dict.fromkeys([digest, *(login_digest(login) for login in logins if login)]))

        await self._refuse_if_locked(principal_id, digests)

        password_hash = (
            account.password_hash
            if account is not None and active
            else await self.password_svc.timing_dummy_hash()
        )
        verified = await self.password_svc.verify_password(
            password_hash=password_hash,
            password=credentials.password,
        )

        if not verified or not active:
            await self._refuse(principal_id, digests, "password")

        # When the password matched: the resets and the event below take time of their own.
        now = utcnow()

        # A success resets the password's own login keys. The principal key is shared with
        # the other factors and only expires with its window, so a right password never clears
        # another factor's guessing run.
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
