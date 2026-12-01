from typing import final

import attrs

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    FactorCredentials,
    ReauthenticationPort,
    login_digest,
    principal_digest,
)
from forze.application.contracts.document import DocumentQueryPort
from forze.application.integrations.authn import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LoginLockoutGuard,
)
from forze.base.exceptions import exc
from forze.base.primitives import utcnow
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.account import ReadPasswordAccount
from ..services import PasswordService
from ._utils import find_password_account_by_principal_id

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ReauthenticationAdapter(ReauthenticationPort):
    """Check an authenticated principal's password again, for step-up.

    Every check counts on one lockout key per principal (:func:`principal_digest`), which no
    login string shares, and on the login keys of every login the active password account
    accepts (its username and email), so a valid session gets no password guesses beyond what
    logging in already allows. Any locked key raises the login's ``throttled`` error, retrying
    at the latest end, before the password is read. A wrong password, or a principal with no
    active password account (checked against the timing dummy hash, as an unknown login is, and
    counted on the principal key alone), records a failure on every key, emits ``LOGIN_FAILED``
    and raises the uniform ``invalid_credentials``. A right one resets the login keys (the
    principal key, shared with the other factors, only expires with its window), emits
    ``REAUTHENTICATED`` and returns ``amr={"pwd"}`` stamped now: the methods are replaced, not
    merged, since one ``auth_time`` cannot say which of several methods was recent.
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
        digest = principal_digest(principal_id)
        account = await find_password_account_by_principal_id(self.pa_qry, principal_id)
        active = account is not None and account.is_active

        # The principal's key, and the login keys of every login the account accepts: an
        # inactive account accepts none. Each key once: a username equal to the email up to
        # case is one login, and charging it twice would lock it at half the threshold.
        logins = (account.username, account.email) if account is not None and active else ()
        digests = list(dict.fromkeys([digest, *(login_digest(login) for login in logins if login)]))

        if self.lockout is not None:
            ends = [
                until for d in digests if (until := await self.lockout.locked_until(d)) is not None
            ]

            if ends:
                if self.events is not None:
                    await self.events.emit(
                        AuthnEventKind.LOGIN_LOCKED,
                        principal_id=principal_id,
                        login_digest=digest,
                        details={"stage": "reauthenticate"},
                    )

                raise exc.throttled(
                    LOCKED_LOGIN_MSG,
                    code=LOCKED_LOGIN_CODE,
                    details={"retry_at": max(ends)},
                )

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
            if self.lockout is not None:
                for d in digests:
                    await self.lockout.record_failure(d)

            if self.events is not None:
                await self.events.emit(
                    AuthnEventKind.LOGIN_FAILED,
                    principal_id=principal_id,
                    login_digest=digest,
                    details={"stage": "reauthenticate", "factor": "password"},
                )

            raise exc.authentication("Invalid credentials", code="invalid_credentials")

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
            session_id=identity.context.session_id if identity.context is not None else None,
        )
