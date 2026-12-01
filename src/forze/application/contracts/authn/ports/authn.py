from collections.abc import Awaitable
from typing import Protocol

from ..value_objects import (
    AccessTokenCredentials,
    ApiKeyCredentials,
    AuthnResult,
    PasswordCredentials,
    WebAuthnAssertionCredentials,
)

# ----------------------- #


class AuthnPort(Protocol):
    """Orchestration facade for authenticating requests by credential type.

    Implementations dispatch to the matching verifier and resolver pair to produce a
    canonical
    :class:`~forze.application.contracts.authn.value_objects.result.AuthnResult`.
    The methods stay separate (rather than collapsing into a single ``authenticate``) to keep
    call-site type narrowing explicit. Each new credential family adds one, which an
    implementation of this port must add too: one that does not serve the family raises
    ``authentication`` with code ``method_disabled``.
    """

    def authenticate_with_password(
        self,
        credentials: PasswordCredentials,
    ) -> Awaitable[AuthnResult]:
        """Authenticate with password credentials and return the boundary authn result."""
        ...

    def authenticate_with_token(
        self,
        credentials: AccessTokenCredentials,
    ) -> Awaitable[AuthnResult]:
        """Authenticate with access-token credentials and return the boundary authn result."""
        ...

    def authenticate_with_api_key(
        self,
        credentials: ApiKeyCredentials,
    ) -> Awaitable[AuthnResult]:
        """Authenticate with API key credentials and return the boundary authn result."""
        ...

    def authenticate_with_webauthn(
        self,
        credentials: WebAuthnAssertionCredentials,
    ) -> Awaitable[AuthnResult]:
        """Authenticate with a passkey assertion and return the boundary authn result."""
        ...
