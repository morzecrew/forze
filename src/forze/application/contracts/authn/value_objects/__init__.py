"""Authn value objects, split by concern.

Importing from :mod:`forze.application.contracts.authn.value_objects` continues to work
as before; submodules expose narrower seams when needed (e.g. resolvers consume only
:class:`~forze.application.contracts.authn.value_objects.assertion.VerifiedAssertion`).
"""

from .assertion import ACT_CLAIM, VerifiedAssertion
from .client import ClientIdentity
from .credentials import (
    AccessTokenCredentials,
    ApiKeyCredentials,
    FactorCredentials,
    PasswordCredentials,
    PasswordFactor,
    RecoveryCodeFactor,
    RefreshTokenCredentials,
    TotpFactor,
)
from .identity import (
    AMR_MAX_LENGTH,
    AMR_MAX_METHODS,
    AuthnContext,
    AuthnIdentity,
    is_amr_method,
)
from .lifetime import CredentialLifetime
from .result import AuthnResult, MfaPending
from .tokens import (
    ApiKeyInfo,
    IssuedAccessToken,
    IssuedApiKey,
    IssuedInvite,
    IssuedPasswordReset,
    IssuedRefreshToken,
    IssuedTokens,
    TotpEnrolment,
)
from .webauthn import (
    WebAuthnAssertionCredentials,
    WebAuthnCeremony,
    WebAuthnCredentialInfo,
    WebAuthnRegistrationCredentials,
)

# ----------------------- #

__all__ = [
    "AccessTokenCredentials",
    "ApiKeyCredentials",
    "AMR_MAX_LENGTH",
    "AMR_MAX_METHODS",
    "AuthnContext",
    "AuthnIdentity",
    "AuthnResult",
    "ClientIdentity",
    "CredentialLifetime",
    "FactorCredentials",
    "IssuedAccessToken",
    "ApiKeyInfo",
    "IssuedApiKey",
    "IssuedInvite",
    "IssuedPasswordReset",
    "IssuedRefreshToken",
    "IssuedTokens",
    "MfaPending",
    "PasswordCredentials",
    "PasswordFactor",
    "RecoveryCodeFactor",
    "RefreshTokenCredentials",
    "TotpEnrolment",
    "TotpFactor",
    "WebAuthnAssertionCredentials",
    "WebAuthnCeremony",
    "WebAuthnCredentialInfo",
    "WebAuthnRegistrationCredentials",
    "ACT_CLAIM",
    "VerifiedAssertion",
    "is_amr_method",
]
