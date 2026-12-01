import attrs

from .webauthn import WebAuthnAssertionCredentials

# ----------------------- #
# Password


@attrs.define(slots=True, kw_only=True, frozen=True)
class PasswordCredentials:
    """Credentials for password authentication."""

    login: str
    """Login name (e.g. username or email address)."""

    password: str = attrs.field(repr=False)
    """Plaintext password."""


# ....................... #
# Factors checked again for an authenticated principal


@attrs.define(slots=True, kw_only=True, frozen=True)
class PasswordFactor:
    """The principal's password, checked again for step-up."""

    password: str = attrs.field(repr=False)
    """Plaintext password."""


@attrs.define(slots=True, kw_only=True, frozen=True)
class TotpFactor:
    """A code from the principal's authenticator app, checked again for step-up."""

    code: str = attrs.field(repr=False)
    """The current TOTP code."""


@attrs.define(slots=True, kw_only=True, frozen=True)
class RecoveryCodeFactor:
    """One of the principal's recovery codes, standing in for its authenticator at login."""

    code: str = attrs.field(repr=False)
    """The recovery code, separators and case ignored."""


type FactorCredentials = (
    PasswordFactor | TotpFactor | RecoveryCodeFactor | WebAuthnAssertionCredentials
)
"""A factor a principal checks after its first: again for its current session (never a
recovery code), or as a login's second factor. A passkey answers a ceremony begun for that
check."""


# ....................... #
# API key


@attrs.define(slots=True, kw_only=True, frozen=True)
class ApiKeyCredentials:
    """Credentials for API key authentication."""

    key: str = attrs.field(repr=False)
    """API key."""

    prefix: str | None = attrs.field(default=None)
    """Optional prefix for the API key."""


# ....................... #
# Access token (verifier-consumed bearer-style credentials)


@attrs.define(slots=True, kw_only=True, frozen=True)
class AccessTokenCredentials:
    """Credentials carrying an access token presented for verification.

    ``scheme`` is a routing/labeling hint (for OAuth2-style ``Bearer ...``
    headers).
    """

    token: str = attrs.field(repr=False)
    """Opaque access token string."""

    scheme: str = attrs.field(default="Bearer")
    """Token scheme label, e.g. ``"Bearer"``."""


# ....................... #
# Refresh token (lifecycle-consumed)


@attrs.define(slots=True, kw_only=True, frozen=True)
class RefreshTokenCredentials:
    """Credentials carrying a refresh token presented for token rotation.

    Refresh tokens are validated by the lifecycle service (digest/expiry/chain),
    never by a token verifier port.
    """

    token: str = attrs.field(repr=False)
    """Opaque refresh token string."""
