"""Handlers for passkeys: registration, login, management, and the passkey re-check."""

from collections.abc import Callable, Sequence
from contextlib import nullcontext

import attrs

from forze.application.contracts.authn import (
    AuthnIdentity,
    AuthnPort,
    MfaPort,
    ReauthenticationPort,
    TokenLifecyclePort,
    WebAuthnAssertionCredentials,
    WebAuthnCeremony,
    WebAuthnCeremonyPort,
    WebAuthnCredentialInfo,
    WebAuthnCredentialLifecyclePort,
    WebAuthnRegistrationCredentials,
)
from forze.application.contracts.execution import Handler
from forze.application.integrations.authn import webauthn_lockout_key

from ..dto import (
    AuthnPrincipalRefDTO,
    AuthnReauthenticateBeginRequestDTO,
    AuthnRenameWebAuthnCredentialDTO,
    AuthnTokenResponseDTO,
    AuthnWebAuthnCeremonyDTO,
    AuthnWebAuthnCredentialDTO,
    AuthnWebAuthnCredentialListDTO,
    AuthnWebAuthnCredentialRefDTO,
    AuthnWebAuthnLoginRequestDTO,
    AuthnWebAuthnRegistrationRequestDTO,
    AuthnWebAuthnResponseDTO,
)
from ._utils import (
    TxScope,
    complete_login,
    require_admin_identity,
    require_identity,
    require_own_identity,
    require_session_identity,
)

# ----------------------- #


def _ceremony(ceremony: WebAuthnCeremony) -> AuthnWebAuthnCeremonyDTO:
    return AuthnWebAuthnCeremonyDTO(
        ceremony_id=ceremony.ceremony_id, options=dict(ceremony.options)
    )


def _credential(info: WebAuthnCredentialInfo) -> AuthnWebAuthnCredentialDTO:
    return AuthnWebAuthnCredentialDTO(
        credential_id=info.credential_id,
        label=info.label,
        created_at=info.created_at,
        last_used_at=info.last_used_at,
        backup_eligible=info.backup_eligible,
        backup_state=info.backup_state,
        transports=list(info.transports),
        is_active=info.is_active,
        rp_id=info.rp_id,
        alg=info.alg,
    )


def _credentials(infos: Sequence[WebAuthnCredentialInfo]) -> AuthnWebAuthnCredentialListDTO:
    return AuthnWebAuthnCredentialListDTO(credentials=[_credential(info) for info in infos])


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnWebAuthnRegisterBegin(
    Handler[AuthnWebAuthnRegistrationRequestDTO, AuthnWebAuthnCeremonyDTO]
):
    """Self-service: start registering a passkey for the current identity."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    ceremonies: WebAuthnCeremonyPort
    """Passkey ceremonies port."""

    async def __call__(self, args: AuthnWebAuthnRegistrationRequestDTO) -> AuthnWebAuthnCeremonyDTO:
        identity = require_own_identity(self.resolver)

        return _ceremony(
            await self.ceremonies.begin_registration(identity, label=args.label, origin=args.origin)
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnWebAuthnRegisterFinish(Handler[AuthnWebAuthnResponseDTO, AuthnWebAuthnCredentialDTO]):
    """Self-service: store the passkey the current identity's registration ceremony created."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    ceremonies: WebAuthnCeremonyPort
    """Passkey ceremonies port."""

    tx: TxScope = nullcontext
    """Opens the transaction the passkey is stored in, which holds the principal's row lock
    until the passkey commits."""

    async def __call__(self, args: AuthnWebAuthnResponseDTO) -> AuthnWebAuthnCredentialDTO:
        identity = require_own_identity(self.resolver)

        async with self.tx():
            info = await self.ceremonies.finish_registration(
                identity,
                WebAuthnRegistrationCredentials(
                    ceremony_id=args.ceremony_id, credential=args.credential
                ),
            )

        return _credential(info)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnWebAuthnLoginBegin(Handler[AuthnWebAuthnLoginRequestDTO, AuthnWebAuthnCeremonyDTO]):
    """Anonymous: start a passkey login. Each call writes a ceremony row, so rate-limit the
    route at the edge, as the password reset request."""

    ceremonies: WebAuthnCeremonyPort
    """Passkey ceremonies port."""

    async def __call__(self, args: AuthnWebAuthnLoginRequestDTO) -> AuthnWebAuthnCeremonyDTO:
        return _ceremony(await self.ceremonies.begin_login(args.login_hint, origin=args.origin))


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnWebAuthnLogin(Handler[AuthnWebAuthnResponseDTO, AuthnTokenResponseDTO]):
    """Anonymous: authenticate with a passkey assertion and issue a token pair, exactly as the
    password login does.

    The assertion is verified outside the transaction. With :attr:`mfa`, a passkey that does
    not complete the login alone answers a pending login, with a ticket and no tokens, whose
    second factors count on the passkey's lockout key.
    """

    authn: AuthnPort
    """Authentication port."""

    token_lifecycle: TokenLifecyclePort
    """Token lifecycle port."""

    tx: TxScope = nullcontext
    """Opens the transaction the tokens are issued in."""

    mfa: MfaPort | None = None
    """The route's multi-factor login; ``None`` when its policy is ``off``."""

    async def __call__(self, args: AuthnWebAuthnResponseDTO) -> AuthnTokenResponseDTO:
        authn = await self.authn.authenticate_with_webauthn(
            WebAuthnAssertionCredentials(ceremony_id=args.ceremony_id, credential=args.credential)
        )
        raw_id = args.credential.get("rawId")

        return await complete_login(
            authn,
            lockout_key=webauthn_lockout_key(raw_id if isinstance(raw_id, str) else ""),
            mfa=self.mfa,
            token_lifecycle=self.token_lifecycle,
            tx=self.tx,
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnListWebAuthnCredentials(Handler[None, AuthnWebAuthnCredentialListDTO]):
    """Self-service: list the current identity's passkeys, revoked ones included."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    lifecycle: WebAuthnCredentialLifecyclePort
    """Passkey management port."""

    async def __call__(self, args: None) -> AuthnWebAuthnCredentialListDTO:
        _ = args

        return _credentials(await self.lifecycle.list(require_identity(self.resolver)))


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnRenameWebAuthnCredential(Handler[AuthnRenameWebAuthnCredentialDTO, None]):
    """Self-service: set the label of one of the current identity's passkeys."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    lifecycle: WebAuthnCredentialLifecyclePort
    """Passkey management port."""

    async def __call__(self, args: AuthnRenameWebAuthnCredentialDTO) -> None:
        await self.lifecycle.rename(require_own_identity(self.resolver), args.id, args.label)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnRevokeWebAuthnCredential(Handler[AuthnWebAuthnCredentialRefDTO, None]):
    """Self-service: revoke one of the current identity's passkeys; another principal's is not
    found."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    lifecycle: WebAuthnCredentialLifecyclePort
    """Passkey management port."""

    async def __call__(self, args: AuthnWebAuthnCredentialRefDTO) -> None:
        await self.lifecycle.revoke(require_own_identity(self.resolver), args.id)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnListPrincipalWebAuthnCredentials(
    Handler[AuthnPrincipalRefDTO, AuthnWebAuthnCredentialListDTO]
):
    """Admin: list any principal's passkeys, revoked ones included."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    lifecycle: WebAuthnCredentialLifecyclePort
    """Passkey management port."""

    async def __call__(self, args: AuthnPrincipalRefDTO) -> AuthnWebAuthnCredentialListDTO:
        require_admin_identity(self.resolver)

        return _credentials(await self.lifecycle.list_principal(args.id))


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnRevokePrincipalWebAuthnCredential(Handler[AuthnWebAuthnCredentialRefDTO, None]):
    """Admin: revoke any principal's passkey, for a user who lost the device."""

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    lifecycle: WebAuthnCredentialLifecyclePort
    """Passkey management port."""

    async def __call__(self, args: AuthnWebAuthnCredentialRefDTO) -> None:
        require_admin_identity(self.resolver)

        await self.lifecycle.revoke_principal(args.id)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnReauthenticateBegin(
    Handler[AuthnReauthenticateBeginRequestDTO | None, AuthnWebAuthnCeremonyDTO]
):
    """Start a passkey check of the caller's own session for ``reauthenticate``, at the relying
    party the request's origin picks; without a request, at the only one.

    Refuses what ``reauthenticate`` refuses: no identity (401), a delegated one
    (``delegate_denied``), a credential naming no session (``reauthentication_unavailable``).
    """

    resolver: Callable[[], AuthnIdentity | None]
    """Callable that resolves the current authenticated identity."""

    reauthentication: ReauthenticationPort
    """Factor re-check port."""

    async def __call__(
        self, args: AuthnReauthenticateBeginRequestDTO | None
    ) -> AuthnWebAuthnCeremonyDTO:
        identity = require_session_identity(self.resolver)
        origin = args.origin if args is not None else None

        return _ceremony(
            await self.reauthentication.begin_reauthentication(identity, origin=origin)
        )
