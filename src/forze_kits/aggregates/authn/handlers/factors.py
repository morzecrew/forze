"""Self-service and admin handlers for TOTP and recovery codes, and the multi-factor login."""

from collections.abc import Callable, Mapping
from contextlib import nullcontext
from typing import Any

import attrs

from forze.application.contracts.authn import (
    AuthnIdentity,
    FactorCredentials,
    MfaPort,
    PasswordFactor,
    RecoveryCodeFactor,
    RecoveryCodesPort,
    TokenLifecyclePort,
    TotpFactor,
    TotpLifecyclePort,
    WebAuthnAssertionCredentials,
    WebAuthnCeremony,
    WebAuthnRegistrationCredentials,
)
from forze.application.contracts.execution import Handler

from ..dto import (
    AuthnLoginResponseDTO,
    AuthnMfaChallengeDTO,
    AuthnMfaChallengeRequestDTO,
    AuthnMfaVerifyRequestDTO,
    AuthnPrincipalRefDTO,
    AuthnRecoveryCodesCountDTO,
    AuthnRecoveryCodesDTO,
    AuthnTotpConfirmRequestDTO,
    AuthnTotpEnrolmentDTO,
)
from ._utils import (
    TxScope,
    require_admin_identity,
    require_identity,
    require_own_identity,
    token_response_from_issued_tokens,
)

# ----------------------- #


def _passkey(
    ceremony_id: str, credential: Mapping[str, Any]
) -> WebAuthnAssertionCredentials | WebAuthnRegistrationCredentials:
    """The browser's answer as a registration when it carries an attestation, an assertion
    otherwise; the ticket decides which one it may be."""

    response = credential.get("response")

    if isinstance(response, Mapping) and "attestationObject" in response:
        return WebAuthnRegistrationCredentials(ceremony_id=ceremony_id, credential=credential)

    return WebAuthnAssertionCredentials(ceremony_id=ceremony_id, credential=credential)


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnTotpEnrol(Handler[None, AuthnTotpEnrolmentDTO]):
    """Self-service: start a TOTP enrolment; the secret is in the body this once."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    totp: TotpLifecyclePort
    """TOTP lifecycle port."""

    async def __call__(self, args: None) -> AuthnTotpEnrolmentDTO:
        _ = args

        enrolment = await self.totp.begin_enrolment(require_own_identity(self.resolver))

        return AuthnTotpEnrolmentDTO(
            enrolment_id=enrolment.enrolment_id,
            secret=enrolment.secret,
            uri=enrolment.uri,
            expires_at=enrolment.expires_at,
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnTotpConfirm(Handler[AuthnTotpConfirmRequestDTO, None]):
    """Self-service: confirm the current identity's TOTP enrolment with a first code.

    Runs outside any transaction, so a failed code's lockout count is never rolled back.
    """

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    totp: TotpLifecyclePort
    """TOTP lifecycle port."""

    async def __call__(self, args: AuthnTotpConfirmRequestDTO) -> None:
        await self.totp.confirm_enrolment(
            require_own_identity(self.resolver), args.enrolment_id, args.code
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnTotpDisable(Handler[None, None]):
    """Self-service: delete the current identity's TOTP credential."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    totp: TotpLifecyclePort
    """TOTP lifecycle port."""

    async def __call__(self, args: None) -> None:
        _ = args

        await self.totp.disable(require_own_identity(self.resolver))


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnTotpReset(Handler[AuthnPrincipalRefDTO, None]):
    """Admin: delete any principal's TOTP credential, for a user who lost the device."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    totp: TotpLifecyclePort
    """TOTP lifecycle port."""

    async def __call__(self, args: AuthnPrincipalRefDTO) -> None:
        require_admin_identity(self.resolver)

        await self.totp.reset(args.id)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnGenerateRecoveryCodes(Handler[None, AuthnRecoveryCodesDTO]):
    """Self-service: replace the current identity's recovery codes; shown this once."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    recovery_codes: RecoveryCodesPort
    """Recovery codes port."""

    async def __call__(self, args: None) -> AuthnRecoveryCodesDTO:
        _ = args

        codes = await self.recovery_codes.generate(require_own_identity(self.resolver))

        return AuthnRecoveryCodesDTO(codes=list(codes))


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnCountRecoveryCodes(Handler[None, AuthnRecoveryCodesCountDTO]):
    """Self-service: count the current identity's unused recovery codes."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    recovery_codes: RecoveryCodesPort
    """Recovery codes port."""

    async def __call__(self, args: None) -> AuthnRecoveryCodesCountDTO:
        _ = args

        remaining = await self.recovery_codes.remaining(require_identity(self.resolver))

        return AuthnRecoveryCodesCountDTO(remaining=remaining)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnMfaChallenge(
    Handler[AuthnMfaChallengeRequestDTO, AuthnTotpEnrolmentDTO | AuthnMfaChallengeDTO]
):
    """Anonymous: start what a pending login needs before its second factor: a passkey
    ceremony, or on an enrolment ticket a TOTP enrolment, whose secret is in the body this
    once, or a passkey registration.

    A route offering passkeys answers :class:`AuthnMfaChallengeDTO`, any other the TOTP
    enrolment's own body.
    """

    mfa: MfaPort
    """Multi-factor login port."""

    passkeys: bool = False
    """Whether the route offers passkeys, and so answers :class:`AuthnMfaChallengeDTO`."""

    async def __call__(
        self, args: AuthnMfaChallengeRequestDTO
    ) -> AuthnTotpEnrolmentDTO | AuthnMfaChallengeDTO:
        started = await self.mfa.challenge(args.ticket, args.factor, origin=args.origin)

        if isinstance(started, WebAuthnCeremony):
            return AuthnMfaChallengeDTO(
                ceremony_id=started.ceremony_id, options=dict(started.options)
            )

        if self.passkeys:
            return AuthnMfaChallengeDTO(
                enrolment_id=started.enrolment_id,
                secret=started.secret,
                uri=started.uri,
                expires_at=started.expires_at,
            )

        return AuthnTotpEnrolmentDTO(
            enrolment_id=started.enrolment_id,
            secret=started.secret,
            uri=started.uri,
            expires_at=started.expires_at,
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnMfaVerify(Handler[AuthnMfaVerifyRequestDTO, AuthnLoginResponseDTO]):
    """Anonymous: complete a pending login with its second factor and issue a token pair.

    The factor is checked outside the transaction, so a failure's lockout count is never rolled
    back; the tokens are issued inside it, as at login. A passkey registered on an enrolment
    ticket is checked and stored in a transaction of its own, which holds the principal's row
    lock until the passkey commits and rolls back a refused registration's ceremony.
    """

    mfa: MfaPort
    """Multi-factor login port."""

    token_lifecycle: TokenLifecyclePort
    """Token lifecycle port."""

    tx: TxScope = nullcontext
    """Opens the transactions the tokens are issued in and a passkey is registered in."""

    async def __call__(self, args: AuthnMfaVerifyRequestDTO) -> AuthnLoginResponseDTO:
        credentials: FactorCredentials | WebAuthnRegistrationCredentials

        if args.totp_code is not None:
            credentials = TotpFactor(code=args.totp_code)

        elif args.recovery_code is not None:
            credentials = RecoveryCodeFactor(code=args.recovery_code)

        elif args.password is not None:
            credentials = PasswordFactor(password=args.password)

        else:
            credentials = _passkey(args.ceremony_id or "", args.credential or {})

        result = await self.mfa.verify(
            args.ticket,
            credentials,
            enrolment_id=args.enrolment_id,
            registration_tx=self.tx,
        )

        async with self.tx():
            tokens = await self.token_lifecycle.issue_tokens(result.identity)

        return token_response_from_issued_tokens(tokens, AuthnLoginResponseDTO)
