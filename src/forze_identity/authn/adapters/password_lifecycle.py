from collections.abc import Callable
from ipaddress import IPv4Address, IPv6Address
from typing import Any, final

import attrs

from forze.application.contracts.authn import (
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    PasswordLifecyclePort,
    PrincipalEligibilityPort,
    login_digest,
)
from forze.application.contracts.document import DocumentCommandPort, DocumentQueryPort
from forze.application.integrations.authn import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LoginLockoutGuard,
    SourceLimiter,
    login_backstops,
    settle_success,
    source_attempt,
)
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.account import (
    PasswordAccount,
    ReadPasswordAccount,
    UpdatePasswordAccountCmd,
)
from ..domain.models.session import (
    CreateSessionCmd,
    ReadSession,
    Session,
    UpdateSessionCmd,
)
from ..services import PasswordService, SessionRevocation
from ._utils import (
    find_password_account_by_authn_identity,
    find_password_account_by_principal_id,
    revoke_sessions_matching,
)

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PasswordLifecycleAdapter(PasswordLifecyclePort):
    """Password lifecycle adapter.

    The current-password check runs under :attr:`source_limit`, before its lockout gate: a
    source over its limit is refused ``source_limited`` and emits ``SOURCE_LIMITED`` with
    ``details={"stage": "password_change"}``; a wrong password keeps its unit, and anything
    else gives it back.
    """

    password_svc: PasswordService
    """Password service."""

    pa_qry: DocumentQueryPort[ReadPasswordAccount]
    """Password account query port."""

    pa_cmd: DocumentCommandPort[
        ReadPasswordAccount,
        PasswordAccount,
        Any,
        UpdatePasswordAccountCmd,
    ]
    """Password account command port."""

    eligibility: PrincipalEligibilityPort
    """Principal eligibility gate."""

    session_qry: DocumentQueryPort[ReadSession] | None = None
    """Session query port; required when ``revoke_sessions_on_password_change``."""

    session_cmd: (
        DocumentCommandPort[
            ReadSession,
            Session,
            CreateSessionCmd,
            UpdateSessionCmd,
        ]
        | None
    ) = None
    """Session command port; required when ``revoke_sessions_on_password_change``."""

    revoke_sessions_on_password_change: bool = True
    """Revoke ALL of the principal's sessions (refresh families and their ``sid``-bound
    access tokens) after a successful password change ("log out everywhere"); the caller
    must re-authenticate with the new password. Opt out to keep existing sessions alive."""

    events: AuthnEventEmitter | None = None
    """Optional authn event emitter (best-effort; ``None`` disables emission).

    Emits ``PASSWORD_CHANGED`` after a successful change."""

    revocation: SessionRevocation | None = None
    """When set, the session revocation raises the principal's epoch."""

    lockout: LoginLockoutGuard | None = None
    """Optional login lockout guard, the one the password login uses; ``None`` disables it.

    The current-password check counts toward the lockout of every login the account
    accepts, its username and its email, so failed logins and wrong current passwords
    share a budget whichever form the login used: a valid session buys no more guesses
    than logging in allows. A check locked through either raises the login's ``throttled``
    error before the password is verified.

    With :attr:`source_limit` set and a client address, the only key a login counts the
    login alone on is its backstop, so the check counts on each login's backstop, with the
    limit's ``login_backstop``, instead of the bare key. Like a login, a passed check never
    resets a backstop; a familiar source does not skip it here."""

    source_limit: SourceLimiter | None = None
    """The source limit the password login runs under; ``None`` without one. With a client
    address the check reserves a failure from it, and beside :attr:`lockout` counts on the
    limit's ``login_backstop``."""

    client_address: Callable[[], IPv4Address | IPv6Address | None] = lambda: None
    """Reads the client address of the current call, per check; only read with
    :attr:`source_limit`."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "revoke_sessions_on_password_change")

        qry_spec = self.pa_qry.spec
        cmd_spec = self.pa_cmd.spec

        forbid_cache_and_history(qry_spec, cmd_spec, label="Password account")

        if self.revoke_sessions_on_password_change:
            if self.session_qry is None or self.session_cmd is None:
                raise exc.configuration(
                    "revoke_sessions_on_password_change requires session_qry and "
                    "session_cmd; wire the session document ports or explicitly "
                    "opt out with revoke_sessions_on_password_change=False",
                )

            forbid_cache_and_history(
                self.session_qry.spec,
                self.session_cmd.spec,
                label="Session",
            )

    # ....................... #

    async def change_password(
        self,
        identity: AuthnIdentity,
        current_password: str,
        new_password: str,
    ) -> None:
        if self.revocation is not None and self.revoke_sessions_on_password_change:
            self.revocation.require_transaction(self.pa_cmd, self.session_cmd)

        await self.eligibility.require_authentication_allowed(identity.principal_id)

        pa = await find_password_account_by_authn_identity(
            self.pa_qry,
            identity,
        )

        if pa is None or not pa.is_active:
            raise exc.authentication("Password account not found")

        # The login lockout counts the login string as typed, and a login accepts the
        # username or the email. Counting on every one the account accepts, on the key a login
        # from this call's address counts the login alone on (the bare key, or with a source
        # limit the backstop), means this check adds no guesses beyond what logging in already
        # allows (see ``lockout``). Each key once: a username equal to the email up to case is
        # one login.
        digests = list(
            dict.fromkeys(login_digest(login) for login in (pa.username, pa.email) if login)
        )
        lockout = self.lockout
        backstops = login_backstops(lockout, self.source_limit, self.client_address, digests)
        keys = backstops or ([(lockout, d) for d in digests] if lockout is not None else [])

        # The source first, so a source over its limit reads no lockout counter.
        async with source_attempt(
            self.source_limit,
            self.client_address,
            self.events,
            principal_id=identity.principal_id,
            details={"stage": "password_change"},
        ) as attempt:
            ends = [
                until for guard, k in keys if (until := await guard.locked_until(k)) is not None
            ]

            if ends:
                raise exc.throttled(
                    LOCKED_LOGIN_MSG,
                    code=LOCKED_LOGIN_CODE,
                    details={"retry_at": max(ends)},
                )

            # Re-authenticate with the current password before allowing the change, so a
            # hijacked session (a valid bearer identity) cannot escalate to a full account
            # takeover by silently resetting the password.
            if not await self.password_svc.verify_password(
                password_hash=pa.password_hash,
                password=current_password,
            ):
                attempt.fail()

                for guard, k in keys:
                    await guard.record_failure(k)

                raise exc.authentication(
                    "Current password is incorrect",
                    code="invalid_credentials",
                )

        # A backstop is never reset, as a login never resets it. The current password passed,
        # so an outage of the lockout's counter here does not refuse the change.
        if not backstops:
            async with settle_success("password_change"):
                for guard, k in keys:
                    await guard.record_success(k)

        new_pwd_hash = await self.password_svc.hash_password(new_password)
        upd_cmd = UpdatePasswordAccountCmd(password_hash=new_pwd_hash)

        # Both hashes ran before the lock, so a deactivation never queues behind them. Locked,
        # an account closed meanwhile is refused, and the write keeps the revision verified,
        # so the store refuses one changed meanwhile.
        locked = await find_password_account_by_principal_id(
            self.pa_qry,
            identity.principal_id,
            lock=True,
        )

        if locked is None or not locked.is_active:
            raise exc.authentication("Password account not found")

        await self.pa_cmd.update(pa.id, pa.rev, upd_cmd, return_new=False)

        # "Log out everywhere": a password change is the canonical response to a
        # suspected credential compromise, so a hijacked session must not survive it.
        # The current session id is not part of AuthnIdentity, so all sessions are
        # revoked and the caller re-authenticates with the new password.
        if self.revoke_sessions_on_password_change:
            if self.revocation is not None:
                await self.revocation.raise_epoch(identity.principal_id)

            # Ports are guaranteed non-None by __attrs_post_init__ when the flag is set.
            await revoke_sessions_matching(
                self.session_qry,  # type: ignore[arg-type]
                self.session_cmd,  # type: ignore[arg-type]
                {"principal_id": identity.principal_id},
            )

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.PASSWORD_CHANGED,
                principal_id=identity.principal_id,
            )
