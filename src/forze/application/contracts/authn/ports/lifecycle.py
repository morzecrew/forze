from collections.abc import Awaitable, Sequence
from datetime import datetime
from typing import Protocol, final
from uuid import UUID

import attrs

from forze.base.exceptions import CoreException, ExceptionKind

from ..value_objects import (
    ApiKeyCredentials,
    ApiKeyInfo,
    AuthnContext,
    AuthnIdentity,
    FactorCredentials,
    IssuedApiKey,
    IssuedTokens,
    RefreshTokenCredentials,
    WebAuthnCeremony,
)

# ----------------------- #


class PasswordLifecyclePort(Protocol):  # pragma: no cover
    """Manage the lifecycle of password accounts for an authenticated subject."""

    def change_password(
        self,
        identity: AuthnIdentity,
        current_password: str,
        new_password: str,
    ) -> Awaitable[None]:
        """Change the password after re-authenticating with the current password."""
        ...


# ....................... #


class ReauthenticationPort(Protocol):  # pragma: no cover
    """Check one factor of an authenticated principal again, for step-up."""

    def reauthenticate(
        self,
        identity: AuthnIdentity,
        credentials: FactorCredentials,
    ) -> Awaitable[AuthnContext]:
        """Check *credentials* for *identity*'s principal and return the context of that check.

        The returned context's ``amr`` holds only the checked factor's methods, never merged
        with the identity's, and its ``auth_time`` is now. Its ``session_id`` is the identity's.

        :raises CoreException: ``authentication`` (``invalid_credentials``) for a wrong factor,
            ``throttled`` (``login_locked``) while the principal's re-checks are locked out.
        """
        ...

    def begin_reauthentication(
        self,
        identity: AuthnIdentity,
        *,
        origin: str | None = None,
    ) -> Awaitable[WebAuthnCeremony]:
        """Start a passkey check of *identity*'s principal, bound to its session: request
        options listing the principal's passkeys at the relying party *origin* picks (see
        :meth:`WebAuthnCeremonyPort.begin_registration`), answered to :meth:`reauthenticate`
        with :class:`WebAuthnAssertionCredentials`.

        :raises CoreException: ``precondition`` (``factor_unavailable``) when the route checks
            no passkeys or the principal holds none; ``authorization``
            (``reauthentication_unavailable``) when *identity* names no session.
        """
        ...


# ....................... #


@final
@attrs.define(slots=True, eq=False)
class RefreshTokenReuseError(CoreException):
    """An already-rotated refresh token was presented: the token-theft signal.

    It renders as the uniform ``Invalid refresh token`` authentication error, so a caller
    cannot tell reuse from any other refused refresh. The principal and the family are
    attributes, never details, so they are not rendered either.

    :meth:`TokenLifecyclePort.refresh_tokens` revokes the family before raising this. Inside a
    transaction the raise rolls that revocation back, so a caller running refresh in one
    catches this once the transaction has ended and revokes the family again in its own.
    """

    principal_id: UUID = attrs.field(kw_only=True)
    """Principal the reused token belongs to."""

    family_id: UUID = attrs.field(kw_only=True)
    """Rotation family to revoke."""

    # ....................... #

    @classmethod
    def detected(cls, principal_id: UUID, family_id: UUID) -> "RefreshTokenReuseError":
        """Build the error for a reused token of ``family_id``."""

        return cls(
            kind=ExceptionKind.AUTHENTICATION,
            summary="Invalid refresh token",
            code=f"core.{ExceptionKind.AUTHENTICATION.value}",
            principal_id=principal_id,
            family_id=family_id,
        )


# ....................... #


class TokenLifecyclePort(Protocol):  # pragma: no cover
    """Issue, refresh, and revoke OAuth2-style token pairs for an authenticated subject.

    ``issue_tokens`` refuses a delegated identity (``delegate_denied``): a token carries the
    principal alone, so one minted for an agent acting for a user would drop the agent.

    ``issue_tokens`` and ``refresh_tokens`` check the principal's eligibility with a locking
    read, so run them in a transaction: on Postgres a deactivation then either waits for the
    new session and revokes it, or commits first and the issue is refused.
    ``refresh_tokens`` must raise :class:`RefreshTokenReuseError` for a reused token, after
    revoking its family: a caller refreshing in a transaction relies on it to commit that
    revocation once its own has rolled back. Within a configured reuse grace it instead
    refuses a just-rotated token, or one losing a concurrent rotation, with the
    ``refresh_superseded`` authentication error and revokes nothing: the caller refreshes
    again with the successor (in cookie mode, already in the shared cookie jar).

    ``reissue_tokens`` rotates the caller's own session after a factor check, as a refresh
    does, so it checks eligibility and holds the epoch like an issue: run it in a transaction
    too. An implementation with no session to rotate raises ``reauthentication_unavailable``.
    """

    def issue_tokens(
        self,
        identity: AuthnIdentity,
        *,
        tenant_id: UUID | None = None,
    ) -> Awaitable[IssuedTokens]: ...

    def refresh_tokens(
        self,
        refresh_token: RefreshTokenCredentials,
    ) -> Awaitable[IssuedTokens]: ...

    def reissue_tokens(self, identity: AuthnIdentity) -> Awaitable[IssuedTokens]:
        """Rotate the session ``identity.context.session_id`` names into a new session of the
        same family and tenant, whose tokens carry ``identity.context``.

        The old session is marked rotated, and its tokens are answered as after a refresh: its
        access token stops verifying under session binding and, under family binding, verifies
        until it expires; its refresh token gets ``refresh_superseded`` within the reuse grace
        and reuse detection after it.

        :raises CoreException: ``authorization`` (``reauthentication_unavailable``) for an
            identity with no session id; ``authorization`` (``delegate_denied``) for a delegated
            one; ``authentication`` (``session_revoked``) for a session that is missing,
            revoked, rotated, expired or another principal's.
        """
        ...

    def revoke_tokens(
        self,
        identity: AuthnIdentity,
    ) -> Awaitable[None]: ...

    def revoke_tokens_by_refresh_token(
        self,
        refresh_token: RefreshTokenCredentials,
    ) -> Awaitable[None]:
        """Revoke what :meth:`revoke_tokens` revokes, for the principal of a live refresh token.

        Logout for a caller holding a refresh token but no usable access token. An unknown,
        revoked, rotated or expired refresh token revokes nothing and raises nothing.
        """
        ...

    def revoke_chain_of_tokens(
        self,
        principal_id: UUID,
        family_id: UUID,
    ) -> Awaitable[None]:
        """Revoke every live session of one rotation family."""
        ...


# ....................... #


class SessionPurgePort(Protocol):  # pragma: no cover
    """Delete expired sessions a token lifecycle keeps outside the ``session_spec`` documents.

    Registered by such a lifecycle so the session purge reaches its sessions as it reaches
    those documents, by the same retention past expiry.
    """

    def purge_expired_sessions(self, *, limit: int, before: datetime) -> Awaitable[int]:
        """Delete up to *limit* sessions whose expiry is at or before *before*, earliest first;
        how many were deleted."""
        ...


# ....................... #


class ApiKeyLifecyclePort(Protocol):  # pragma: no cover
    """Manage the lifecycle of API keys for an authenticated subject."""

    def issue_api_key(
        self,
        identity: AuthnIdentity,
        *,
        actor_principal_id: UUID | None = None,
        label: str | None = None,
    ) -> Awaitable[IssuedApiKey]: ...

    def list_api_keys(
        self,
        identity: AuthnIdentity,
    ) -> Awaitable[Sequence[ApiKeyInfo]]: ...

    def refresh_api_key(
        self,
        credentials: ApiKeyCredentials,
    ) -> Awaitable[IssuedApiKey]: ...

    def revoke_api_key(
        self,
        identity: AuthnIdentity,
        key_id: str,
    ) -> Awaitable[None]: ...

    def revoke_many_api_keys(
        self,
        identity: AuthnIdentity,
        key_ids: Sequence[str],
    ) -> Awaitable[None]: ...

    def list_principal_api_keys(self, principal_id: UUID) -> Awaitable[Sequence[ApiKeyInfo]]:
        """List any principal's API keys, revoked ones included, as an administrator.

        Non-secret descriptors, as :meth:`list_api_keys` returns. No identity is checked
        here, as for :meth:`revoke_principal_api_key`, and the lookup is global: API-key
        accounts are not tenant-scoped. A principal with no keys, or none at all, lists
        empty.
        """
        ...

    def revoke_principal_api_key(self, key_id: str) -> Awaitable[None]:
        """Revoke any principal's API key, as an administrator.

        No identity is checked here: who may revoke another principal's key is the
        calling operation's authorization to settle. The key is found by id alone, in every
        tenant, since API-key accounts are not tenant-scoped. An unknown key is
        ``not_found``; a revoked one is left as it is and answers as a revocation does.
        """
        ...
