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
from .result import AuthnResult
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
    "PasswordCredentials",
    "PasswordFactor",
    "RefreshTokenCredentials",
    "TotpEnrolment",
    "TotpFactor",
    "ACT_CLAIM",
    "VerifiedAssertion",
    "is_amr_method",
]
