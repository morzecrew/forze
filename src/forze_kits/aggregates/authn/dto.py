from datetime import datetime
from typing import Literal, Self
from uuid import UUID

from pydantic import Field, model_validator

from forze.application.contracts.authn import SecondFactor
from forze.domain.models import BaseDTO

# ----------------------- #


class AuthnLoginRequestDTO(BaseDTO):
    """DTO for authentication login request."""

    login: str
    """Login name (e.g. username or email address)."""

    password: str
    """Plaintext password."""


# ....................... #


class AuthnRefreshRequestDTO(BaseDTO):
    """DTO for authentication refresh request."""

    refresh_token: str
    """Refresh token."""


# ....................... #


class AuthnChangePasswordRequestDTO(BaseDTO):
    """DTO for authentication change-password request."""

    current_password: str
    """Current plaintext password; re-authenticated before the change is applied."""

    new_password: str
    """New plaintext password to set on the current identity's password account."""


# ....................... #


class AuthnReauthenticateRequestDTO(BaseDTO):
    """DTO for checking one factor again for the current session: the password or a TOTP
    code."""

    password: str | None = None
    """The current identity's plaintext password."""

    totp_code: str | None = None
    """A code from the current identity's authenticator app, on a route offering TOTP."""

    # ....................... #

    @model_validator(mode="after")
    def _one_factor(self) -> Self:
        if (self.password is None) == (self.totp_code is None):
            raise ValueError("Give exactly one factor: password or totp_code")

        return self


# ....................... #


class AuthnRequestPasswordResetDTO(BaseDTO):
    """DTO for requesting a self-service password reset."""

    login: str
    """Login name the reset is requested for (e.g. username or email address)."""


# ....................... #


class AuthnPasswordResetAckDTO(BaseDTO):
    """Uniform acknowledgment for a password reset request (202-shaped).

    Returned for **every** request — known and unknown logins alike — so the
    response neither confirms nor denies that an account exists (no account
    enumeration). The reset token itself never appears here; it reaches the
    account holder out of band (see ``AuthnRequestPasswordReset``).
    """

    detail: str = "If an account exists for this login, a password reset has been initiated."
    """Static, login-independent acknowledgment text."""


# ....................... #


class AuthnResetPasswordDTO(BaseDTO):
    """DTO for confirming a self-service password reset."""

    token: str
    """Single-use reset token received out of band."""

    new_password: str
    """New plaintext password to set once the token verifies."""


# ....................... #


class AuthnTokenResponseDTO(BaseDTO):
    """DTO for authentication token response.

    Mirrors the OAuth2 token response shape; ``expires_in`` fields are seconds.
    Carriers (header/cookie) decide whether to leave token strings in the body
    or strip them (the body still describes scheme + lifetime so cookie clients
    know how long the credential is valid).
    """

    access_token: str | None = None
    """Access token; ``None`` when transported via cookie and stripped from body."""

    refresh_token: str | None = None
    """Refresh token; ``None`` when transported via cookie and stripped from body."""

    access_token_type: str = "Bearer"
    """Access token scheme label (e.g. ``Bearer``)."""

    access_expires_in: int | None = None
    """Lifetime of the access token in seconds, when known."""

    refresh_expires_in: int | None = None
    """Lifetime of the refresh token in seconds, when known."""


# ....................... #


class AuthnLoginResponseDTO(AuthnTokenResponseDTO):
    """A login's response where a second factor may still be due: the token response, or a
    pending login carrying no tokens.

    Declared only by operations that can answer a pending login, so the token response's
    schema stays as it is everywhere else. A route dropping ``None`` fields renders a completed
    login exactly like the token response.
    """

    mfa_required: bool | None = None
    """``True`` when the login waits for a second factor; the body then carries no tokens."""

    ticket: str | None = None
    """Single-use token naming the pending login; send it to ``mfa_verify``."""

    factors: list[SecondFactor] | None = None
    """The factors the principal can use now, or can enrol when ``enrolment_required``."""

    enrolment_required: bool | None = None
    """Whether the principal must enrol a factor (``mfa_challenge``) to finish logging in."""


# ....................... #


class AuthnMfaChallengeRequestDTO(BaseDTO):
    """DTO asking what a pending login needs before it verifies a factor."""

    ticket: str
    """The pending login's ticket."""

    factor: Literal["totp"]
    """The factor to prepare: on an enrolment ticket, ``totp`` starts its enrolment."""


# ....................... #


class AuthnMfaVerifyRequestDTO(BaseDTO):
    """DTO completing a pending login with one second factor."""

    ticket: str
    """The pending login's ticket."""

    totp_code: str | None = None
    """A code from the principal's authenticator app."""

    recovery_code: str | None = None
    """One of the principal's recovery codes."""

    enrolment_id: str | None = None
    """On an enrolment ticket, the enrolment ``mfa_challenge`` started; ``totp_code`` is then
    its first code."""

    # ....................... #

    @model_validator(mode="after")
    def _one_factor(self) -> Self:
        given = [code for code in (self.totp_code, self.recovery_code) if code is not None]

        # A blank code is a malformed request, never a wrong guess to count.
        if len(given) != 1 or not given[0].strip():
            raise ValueError("Give exactly one non-blank factor: totp_code or recovery_code")

        return self


# ....................... #


class AuthnIssueApiKeyRequestDTO(BaseDTO):
    """DTO for a self-service API-key issuance request.

    The subject is the *current* authenticated identity (you mint keys for
    yourself); the request only carries optional metadata.
    """

    label: str | None = None
    """Optional human label for the key (e.g. "ChatGPT connection")."""

    actor_principal_id: UUID | None = None
    """Optional delegation agent: mint a user→agent key acting as this principal.
    The app decides which agents a caller may name; the engine still caps the key
    at the intersection of the user's and the agent's grants."""


# ....................... #


class AuthnIssuedApiKeyDTO(BaseDTO):
    """Response for a freshly issued API key — the **secret appears once**.

    Like the token response, this carries minted credential material in the body
    by design; it is the only time the raw key is returned. Persist it client-side
    now — subsequent listings expose only the non-secret ``hint``.
    """

    api_key: str
    """The raw API key. Shown once; never retrievable again."""

    key_id: str | None = None
    """Identifier of the key (used to revoke it)."""

    prefix: str | None = None
    """Presentation/routing prefix, when the key carries one."""

    hint: str | None = None
    """Non-secret fingerprint for later display."""

    label: str | None = None
    """The label echoed back (or ``None``)."""

    expires_at: datetime | None = None
    """Absolute expiry, or ``None`` for a non-expiring key."""


# ....................... #


class AuthnApiKeyListItemDTO(BaseDTO):
    """One non-secret key descriptor in a principal's key list."""

    key_id: UUID
    """Identifier of the key (used to revoke it)."""

    hint: str | None = None
    """Non-secret fingerprint of the key; ``None`` only on a key minted before hints existed, which
    a route that drops null fields leaves out."""

    label: str | None = None
    """Optional human label; display ``label or hint``."""

    actor_principal_id: UUID | None = None
    """Delegation agent the key acts as, when it is a user→agent key."""

    prefix: str | None = None
    """Presentation/routing prefix, when the key carries one."""

    is_active: bool
    """Whether the key is still usable."""

    created_at: datetime
    """When the key was issued."""

    expires_at: datetime | None = None
    """Absolute expiry, or ``None`` for a non-expiring key."""


# ....................... #


class AuthnApiKeyListDTO(BaseDTO):
    """A principal's API keys (non-secret descriptors)."""

    keys: list[AuthnApiKeyListItemDTO] = Field(default_factory=list)
    """The principal's keys, newest-first ordering left to the adapter."""


# ....................... #


class AuthnPrincipalRefDTO(BaseDTO):
    """DTO naming a principal an administrator acts on."""

    id: UUID
    """Identifier of the principal."""


# ....................... #


class AuthnRevokeApiKeyRequestDTO(BaseDTO):
    """DTO naming an API key to revoke: one of the current identity's, or any principal's for
    an administrator."""

    id: UUID
    """Identifier of the key to revoke (``key_id`` from issuance/listing)."""


# ....................... #


class AuthnTotpEnrolmentDTO(BaseDTO):
    """A started TOTP enrolment — the **secret appears once**, like an issued API key."""

    enrolment_id: str
    """Single-use token naming the enrolment; send it back with the first code."""

    secret: str
    """The shared secret, base32 without padding, for manual entry."""

    uri: str
    """``otpauth://totp/`` URI carrying the secret, to render as a QR code."""

    expires_at: datetime
    """When the enrolment stops being confirmable."""


# ....................... #


class AuthnTotpConfirmRequestDTO(BaseDTO):
    """DTO confirming a TOTP enrolment."""

    enrolment_id: str
    """The token the enrolment returned."""

    code: str
    """The code the authenticator app shows now."""


# ....................... #


class AuthnRecoveryCodesDTO(BaseDTO):
    """A fresh set of recovery codes — **shown once**; the previous set stops working."""

    codes: list[str]
    """The codes, each usable once."""


# ....................... #


class AuthnRecoveryCodesCountDTO(BaseDTO):
    """How many recovery codes are left."""

    remaining: int
    """Unused codes in the current set."""
