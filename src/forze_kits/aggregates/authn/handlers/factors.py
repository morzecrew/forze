"""Self-service and admin handlers for TOTP and recovery codes, and the multi-factor login."""

from collections.abc import Callable
from contextlib import nullcontext

import attrs

from forze.application.contracts.authn import (
    AuthnIdentity,
    FactorCredentials,
    MfaPort,
    RecoveryCodeFactor,
    RecoveryCodesPort,
    TokenLifecyclePort,
    TotpFactor,
    TotpLifecyclePort,
)
from forze.application.contracts.execution import Handler

from ..dto import (
    AuthnLoginResponseDTO,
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
class AuthnMfaChallenge(Handler[AuthnMfaChallengeRequestDTO, AuthnTotpEnrolmentDTO]):
    """Anonymous: start what a pending login needs before its second factor. On an enrolment
    ticket that is a TOTP enrolment, whose secret is in the body this once."""

    mfa: MfaPort
    """Multi-factor login port."""

    async def __call__(self, args: AuthnMfaChallengeRequestDTO) -> AuthnTotpEnrolmentDTO:
        enrolment = await self.mfa.challenge(args.ticket, args.factor)

        return AuthnTotpEnrolmentDTO(
            enrolment_id=enrolment.enrolment_id,
            secret=enrolment.secret,
            uri=enrolment.uri,
            expires_at=enrolment.expires_at,
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnMfaVerify(Handler[AuthnMfaVerifyRequestDTO, AuthnLoginResponseDTO]):
    """Anonymous: complete a pending login with its second factor and issue a token pair.

    The factor is checked outside the transaction, so a failure's lockout count is never rolled
    back; the tokens are issued inside it, as at login.
    """

    mfa: MfaPort
    """Multi-factor login port."""

    token_lifecycle: TokenLifecyclePort
    """Token lifecycle port."""

    tx: TxScope = nullcontext
    """Opens the transaction the tokens are issued in."""

    async def __call__(self, args: AuthnMfaVerifyRequestDTO) -> AuthnLoginResponseDTO:
        credentials: FactorCredentials = (
            TotpFactor(code=args.totp_code)
            if args.totp_code is not None
            else RecoveryCodeFactor(code=args.recovery_code or "")
        )
        result = await self.mfa.verify(args.ticket, credentials, enrolment_id=args.enrolment_id)

        async with self.tx():
            tokens = await self.token_lifecycle.issue_tokens(result.identity)

        return token_response_from_issued_tokens(tokens, AuthnLoginResponseDTO)
