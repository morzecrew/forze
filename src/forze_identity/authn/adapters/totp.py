import base64
from collections.abc import Callable
from ipaddress import IPv4Address, IPv6Address
from typing import Final, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    TotpEnrolment,
    TotpLifecyclePort,
    TotpVerifierPort,
    VerifiedAssertion,
    principal_digest,
)
from forze.application.contracts.crypto import BytesCipherPort
from forze.application.contracts.document import DocumentCommandPort, DocumentQueryPort
from forze.application.integrations.authn import (
    LOCKED_LOGIN_CODE,
    LOCKED_LOGIN_MSG,
    LoginLockoutGuard,
    SourceLimiter,
    source_attempt,
)
from forze.application.integrations.series import unopenable
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import utcnow
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.constants import ISSUER_FORZE_TOTP
from ..domain.models.account import ReadPasswordAccount
from ..domain.models.factors import (
    CreateTotpCredentialCmd,
    ReadAuthnChallenge,
    ReadTotpCredential,
    TotpAlgorithm,
    TotpCredential,
    UpdateTotpCredentialCmd,
)
from ..services.totp import (
    TOTP_PERIOD,
    TotpConfig,
    b32_secret,
    generate_totp_secret,
    match_step,
    normalize_totp_code,
    otpauth_uri,
    totp_step,
)
from ._utils import find_password_account_by_principal_id, lost_write_race
from .challenge_store import AuthnChallengeStore

# ----------------------- #

_SEALED: Final = "sealed:"
_PLAIN: Final = "plain:"

TotpCommands = DocumentCommandPort[
    ReadTotpCredential,
    TotpCredential,
    CreateTotpCredentialCmd,
    UpdateTotpCredentialCmd,
]


def _invalid_code() -> CoreException:
    return exc.authentication("Invalid code", code="invalid_credentials")


def _invalid_enrolment() -> CoreException:
    return exc.authentication("Invalid or expired TOTP enrolment", code="totp_enrolment_invalid")


def _already_enrolled() -> CoreException:
    return exc.conflict("TOTP is already enrolled", code="totp_already_enrolled")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class TotpAdapter(TotpLifecyclePort, TotpVerifierPort):
    """TOTP enrolment and verification over a credential document and the challenge store.

    The secret is sealed by the keyring with no tenant and the principal in the associated
    data: enrolment and login run under different tenants, so a tenant-bound seal would never
    open again. A pending enrolment is a challenge row; the credential exists once a code
    confirms it, and the sealed secret moves over unchanged.

    The last accepted step is advanced by a revision-checked write, so of two concurrent
    requests with one code exactly one passes.

    :meth:`confirm_enrolment` runs under :attr:`source_limit`, before its lockout gate: a source
    over its limit is refused ``source_limited`` and emits ``SOURCE_LIMITED`` with
    ``details={"stage": "totp_confirmation"}``; a wrong code keeps its reservation, and anything
    else gives it back.
    """

    config: TotpConfig
    """TOTP parameters and acknowledgements."""

    challenges: AuthnChallengeStore
    """Where pending enrolments live."""

    qry: DocumentQueryPort[ReadTotpCredential]
    """TOTP credential query port."""

    cmd: TotpCommands
    """TOTP credential command port."""

    cipher: BytesCipherPort | None = None
    """Keyring sealing the secrets; ``None`` stores them in the clear, only when acknowledged."""

    lockout: LoginLockoutGuard | None = None
    """Lockout counting failed confirmations per principal; ``None`` only when acknowledged."""

    pa_qry: DocumentQueryPort[ReadPasswordAccount] | None = None
    """Password accounts, whose login labels the enrolment; without it, the principal id does."""

    events: AuthnEventEmitter | None = None
    """Emits ``FACTOR_ENROLLED`` on a confirmation and ``FACTOR_REMOVED`` on a disable or a
    reset; ``None`` disables emission."""

    source_limit: SourceLimiter | None = None
    """The module's source limit, which a confirmation reserves a failure from for the client
    address; ``None`` without one."""

    client_address: Callable[[], IPv4Address | IPv6Address | None] = lambda: None
    """Reads the client address of the current call, per confirmation; only read with
    :attr:`source_limit`."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        forbid_cache_and_history(self.qry.spec, self.cmd.spec, label="TOTP credential")

        if self.cipher is None and not self.config.acknowledge_plaintext:
            raise exc.configuration(
                "TOTP needs a keyring to seal its secrets: wire KeyringDepKey, or pass "
                "TotpConfig(acknowledge_plaintext=True) to store them in the clear.",
                code="totp_keyring_missing",
            )

        if self.lockout is None and not self.config.acknowledge_no_lockout:
            raise exc.configuration(
                "TOTP needs a lockout guard, since a code holds about 20 bits: configure "
                "AuthnDepsModule(lockout=...), or pass TotpConfig(acknowledge_no_lockout=True).",
                code="totp_lockout_missing",
            )

    # ....................... #

    @staticmethod
    def _aad(principal_id: UUID) -> bytes:
        return f"forze:authn:totp|principal={principal_id}".encode()

    async def _seal(self, principal_id: UUID, secret: bytes) -> str:
        if self.cipher is None:
            return _PLAIN + base64.b64encode(secret).decode("ascii")

        blob = await self.cipher.encrypt(secret, tenant=None, aad=self._aad(principal_id))

        return _SEALED + base64.b64encode(blob).decode("ascii")

    async def _open(self, principal_id: UUID, stored: str) -> bytes:
        """The secret *stored* holds. A sealed adapter refuses a plain row and the reverse, so a
        development row never reaches production silently."""

        expected = _PLAIN if self.cipher is None else _SEALED

        if not stored.startswith(expected):
            raise exc.configuration(
                f"A stored TOTP secret is not {expected.rstrip(':')}, as this adapter requires",
                code="totp_secret_unreadable",
            )

        unreadable = exc.internal(
            "A stored TOTP secret cannot be opened", code="totp_secret_unreadable"
        )

        try:
            raw = base64.b64decode(stored.removeprefix(expected), validate=True)

        except ValueError as error:
            raise unreadable from error

        if self.cipher is None:
            return raw

        try:
            return await self.cipher.decrypt(raw, aad=self._aad(principal_id), tenant=None)

        except CoreException as error:
            # A locked, revoked or unreachable key keeps its own error; only a secret that
            # does not open is unreadable.
            if unopenable(error):
                raise unreadable from error

            raise

    # ....................... #

    async def _credential(self, principal_id: UUID) -> ReadTotpCredential | None:
        return await self.qry.find(filters={"$values": {"principal_id": principal_id}})

    async def enrolled(self, principal_id: UUID) -> bool:
        """Whether *principal_id* holds a confirmed, active TOTP credential."""

        credential = await self._credential(principal_id)

        return credential is not None and credential.is_active

    async def _require_unlocked(self, key: str) -> None:
        locked_until = await self.lockout.locked_until(key) if self.lockout is not None else None

        if locked_until is not None:
            raise exc.throttled(
                LOCKED_LOGIN_MSG,
                code=LOCKED_LOGIN_CODE,
                details={"retry_at": locked_until},
            )

    def _match(
        self, secret: bytes, code: str, *, digits: int, algorithm: TotpAlgorithm
    ) -> int | None:
        normalized = normalize_totp_code(code, digits)

        if normalized is None:
            return None

        return match_step(
            secret,
            normalized,
            step=totp_step(utcnow()),
            window=self.config.window,
            digits=digits,
            algorithm=algorithm,
        )

    # ....................... #

    async def begin_enrolment(
        self,
        identity: AuthnIdentity,
        *,
        account: str | None = None,
    ) -> TotpEnrolment:
        principal_id = identity.principal_id
        existing = await self._credential(principal_id)

        if existing is not None and existing.is_active:
            raise _already_enrolled()

        if account is None:
            login = (
                await find_password_account_by_principal_id(self.pa_qry, principal_id)
                if self.pa_qry is not None
                else None
            )
            account = login.username if login is not None else str(principal_id)

        secret = generate_totp_secret(self.config.algorithm)
        token, row = await self.challenges.issue(
            "totp_enrolment",
            principal_id=principal_id,
            ttl=self.config.enrolment_ttl,
            payload={
                "secret": await self._seal(principal_id, secret),
                "algorithm": self.config.algorithm,
                "digits": self.config.digits,
                "period": TOTP_PERIOD,
            },
        )

        return TotpEnrolment(
            enrolment_id=token,
            secret=b32_secret(secret),
            uri=otpauth_uri(
                secret,
                issuer=self.config.issuer,
                account=account,
                algorithm=self.config.algorithm,
                digits=self.config.digits,
            ),
            expires_at=row.expires_at,
        )

    # ....................... #

    async def confirm_enrolment(
        self,
        identity: AuthnIdentity,
        enrolment_id: str,
        code: str,
    ) -> None:
        key = principal_digest(identity.principal_id)

        # The source first, so a source over its limit reads no lockout counter.
        async with source_attempt(
            self.source_limit,
            self.client_address,
            self.events,
            principal_id=identity.principal_id,
            login_digest=key,
            details={"stage": "totp_confirmation"},
        ) as attempt:
            await self._require_unlocked(key)

            try:
                await self.complete_enrolment(identity.principal_id, enrolment_id, code)

            except CoreException as error:
                if error.code == "invalid_credentials":
                    attempt.fail()

                    if self.lockout is not None:
                        await self.lockout.record_failure(key)

                raise

    async def complete_enrolment(self, principal_id: UUID, enrolment_id: str, code: str) -> None:
        """:meth:`confirm_enrolment` without the lockout, for a caller that checks and counts
        the principal's keys itself, as a multi-factor login does."""

        row = await self.challenges.find_live("totp_enrolment", enrolment_id)

        if row is None or row.principal_id != principal_id:
            raise _invalid_enrolment()

        payload = row.payload
        secret = await self._open(principal_id, payload["secret"])
        step = self._match(secret, code, digits=payload["digits"], algorithm=payload["algorithm"])

        if step is None:
            raise _invalid_code()

        await self._replace_credential(row, principal_id, step)

    async def _replace_credential(
        self,
        row: ReadAuthnChallenge,
        principal_id: UUID,
        step: int,
    ) -> None:
        """Consume the enrolment, then create the credential from it. Without a transaction a
        failure between the two leaves a consumed enrolment and no credential: the user starts
        again."""

        existing = await self._credential(principal_id)

        if existing is not None and existing.is_active:
            raise _already_enrolled()

        if await self.challenges.consume(row) is None:
            raise _invalid_enrolment()

        # A deactivated principal's leftover holds the unique principal index.
        if existing is not None:
            await self._kill(existing.id)

        try:
            await self.cmd.create(
                CreateTotpCredentialCmd(
                    principal_id=principal_id,
                    secret=row.payload["secret"],
                    algorithm=row.payload["algorithm"],
                    digits=row.payload["digits"],
                    period=row.payload["period"],
                    last_step=step,
                ),
                return_new=False,
            )

        except CoreException as error:
            # A concurrent confirmation of another enrolment created it first.
            if error.kind is ExceptionKind.CONFLICT:
                raise _already_enrolled() from error

            raise

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.FACTOR_ENROLLED,
                principal_id=principal_id,
                details={"factor": "totp"},
            )

    # ....................... #

    async def disable(self, identity: AuthnIdentity) -> None:
        await self._remove(identity.principal_id, revoked_by="owner")

    async def reset(self, principal_id: UUID) -> None:
        await self._remove(principal_id, revoked_by="admin")

    async def _remove(self, principal_id: UUID, *, revoked_by: str) -> None:
        existing = await self._credential(principal_id)

        # A deactivated principal's leftover is no factor: deleting it removes none.
        if existing is None or not await self._kill(existing.id) or not existing.is_active:
            return

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.FACTOR_REMOVED,
                principal_id=principal_id,
                details={"factor": "totp", "revoked_by": revoked_by},
            )

    async def _kill(self, pk: UUID) -> bool:
        """Delete a credential row; ``False`` when a concurrent call deleted it first."""

        try:
            await self.cmd.kill(pk)

        except CoreException as error:
            if error.kind is not ExceptionKind.NOT_FOUND:
                raise

            return False

        return True

    # ....................... #

    async def verify_totp(self, principal_id: UUID, code: str) -> VerifiedAssertion:
        credential = await self._credential(principal_id)

        if credential is None or not credential.is_active:
            raise _invalid_code()

        secret = await self._open(principal_id, credential.secret)
        step = self._match(secret, code, digits=credential.digits, algorithm=credential.algorithm)

        # A code is accepted once, and never one older than the last accepted.
        if step is None or step <= credential.last_step:
            raise _invalid_code()

        try:
            await self.cmd.update(
                credential.id,
                credential.rev,
                UpdateTotpCredentialCmd(last_step=step),
                return_new=False,
                merge=False,
            )

        except CoreException as error:
            # A concurrent request with this code moved the row first, or a disable removed it.
            if lost_write_race(error):
                raise _invalid_code() from error

            raise

        return VerifiedAssertion(
            issuer=ISSUER_FORZE_TOTP,
            subject=str(principal_id),
            context=AuthnContext(amr=frozenset({"otp"}), auth_time=utcnow()),
        )
