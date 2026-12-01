"""Self-service and admin handlers for TOTP and recovery codes."""

from collections.abc import Callable

import attrs

from forze.application.contracts.authn import (
    AuthnIdentity,
    RecoveryCodesPort,
    TotpLifecyclePort,
)
from forze.application.contracts.execution import Handler

from ..dto import (
    AuthnPrincipalRefDTO,
    AuthnRecoveryCodesCountDTO,
    AuthnRecoveryCodesDTO,
    AuthnTotpConfirmRequestDTO,
    AuthnTotpEnrolmentDTO,
)
from ._utils import require_admin_identity, require_identity, require_own_identity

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
