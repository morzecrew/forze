from collections.abc import Awaitable, Sequence
from typing import Protocol
from uuid import UUID

from ..value_objects import (
    AuthnIdentity,
    WebAuthnCeremony,
    WebAuthnCredentialInfo,
    WebAuthnRegistrationCredentials,
)

# ----------------------- #


class WebAuthnCeremonyPort(Protocol):  # pragma: no cover
    """Start and finish passkey ceremonies, each a single-use server-side challenge."""

    def begin_registration(
        self,
        identity: AuthnIdentity,
        *,
        label: str | None = None,
    ) -> Awaitable[WebAuthnCeremony]:
        """Start registering a passkey for the identity's principal.

        :param label: Human label stored with the passkey.
        :returns: Creation options whose ``excludeCredentials`` lists the principal's passkeys.
        :raises CoreException: ``validation`` (``webauthn_registration_failed``) when the
            principal holds the most passkeys allowed.
        """
        ...

    def finish_registration(
        self,
        identity: AuthnIdentity,
        credentials: WebAuthnRegistrationCredentials,
    ) -> Awaitable[WebAuthnCredentialInfo]:
        """Consume the identity's registration ceremony, verify the response, and store the
        passkey.

        :raises CoreException: ``validation`` (``webauthn_registration_failed``) for every
            failure, alike, a credential id already registered to anyone included.
        """
        ...

    def begin_login(self, login_hint: str | None) -> Awaitable[WebAuthnCeremony]:
        """Start a passkey login.

        :param login_hint: ``None`` for a usernameless login with a discoverable passkey;
            otherwise the login whose passkeys the options list, when the configuration allows
            hints.
        :raises CoreException: ``validation`` (``webauthn_login_hint_disabled``) for a hint
            while hints are off, whatever the login.
        """
        ...


# ....................... #


class WebAuthnCredentialLifecyclePort(Protocol):  # pragma: no cover
    """List, rename and revoke passkeys: a principal's own, or any, as an administrator."""

    def list(self, identity: AuthnIdentity) -> Awaitable[Sequence[WebAuthnCredentialInfo]]:
        """The identity's passkeys, revoked ones included."""
        ...

    def rename(
        self,
        identity: AuthnIdentity,
        credential_id: str,
        label: str | None,
    ) -> Awaitable[None]:
        """Set the label of one of the identity's passkeys.

        :raises CoreException: ``not_found`` (``webauthn_credential_not_found``) for a passkey
            the identity does not hold.
        """
        ...

    def revoke(self, identity: AuthnIdentity, credential_id: str) -> Awaitable[None]:
        """Revoke one of the identity's passkeys; revoking a revoked one does nothing.

        :raises CoreException: ``not_found`` (``webauthn_credential_not_found``) for a passkey
            the identity does not hold.
        """
        ...

    def list_principal(self, principal_id: UUID) -> Awaitable[Sequence[WebAuthnCredentialInfo]]:
        """Any principal's passkeys, as an administrator."""
        ...

    def revoke_principal(self, credential_id: str) -> Awaitable[None]:
        """Revoke any passkey, as an administrator.

        :raises CoreException: ``not_found`` (``webauthn_credential_not_found``) for an unknown
            passkey.
        """
        ...
