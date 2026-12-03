"""Passkey credentials: a public key per authenticator, with what verifying it needs."""

from datetime import datetime
from uuid import UUID

from pydantic import Field

from forze.base.primitives import Int64
from forze.domain.models import (
    BaseDTO,
    CoreModel,
    CreateDocumentCmd,
    Document,
    ReadDocument,
)

from ..mixins import IsActiveMixin

# ----------------------- #


class WebAuthnCredentialImmutableFields(CoreModel):
    """Immutable fields of a registered passkey."""

    principal_id: UUID = Field(frozen=True)
    """Principal the passkey belongs to."""

    credential_id: str = Field(frozen=True)
    """The authenticator's credential id, base64url; unique across the store."""

    public_key: str = Field(frozen=True)
    """The COSE public key, base64url."""

    alg: int = Field(frozen=True)
    """COSE algorithm of the key."""

    transports: list[str] = Field(frozen=True, default_factory=list[str])
    """Transports the browser reported at registration."""

    aaguid: str = Field(frozen=True)
    """The authenticator's model id as it reported it, unattested."""

    backup_eligible: bool = Field(frozen=True)
    """Whether the authenticator reported the key as one that can be synced; fixed for the key's
    life, so an assertion reporting otherwise is refused."""

    uv_at_registration: bool = Field(frozen=True)
    """Whether the authenticator verified the user at registration."""

    user_handle: str = Field(frozen=True)
    """The handle stored on the authenticator, base64url, shared by the principal's passkeys at
    one relying party and never its id: its first passkey's there, or for its first, an HMAC of
    the relying party id and the principal id under the challenge pepper."""

    rp_id: str | None = Field(frozen=True, default=None)
    """The relying party the passkey was registered at; ``None`` for one registered before
    relying parties were recorded, which belongs to the primary."""


class WebAuthnCredentialMutableFields(CoreModel):
    """Mutable fields of a registered passkey."""

    sign_count: Int64
    """The signature counter of the last accepted assertion; a 32-bit unsigned value."""

    backup_state: bool
    """Whether the authenticator last reported the key as synced."""

    label: str | None = None
    """Optional human label."""

    last_used_at: datetime | None = None
    """When the passkey last passed a login."""


class WebAuthnCredential(
    Document,
    WebAuthnCredentialImmutableFields,
    WebAuthnCredentialMutableFields,
    IsActiveMixin,
):
    """A principal's registered passkey."""


class CreateWebAuthnCredentialCmd(
    CreateDocumentCmd,
    WebAuthnCredentialImmutableFields,
    WebAuthnCredentialMutableFields,
):
    """Create passkey command."""


class UpdateWebAuthnCredentialCmd(BaseDTO):
    """Update passkey command."""

    sign_count: Int64 | None = None
    """Counter of the assertion just accepted."""

    backup_state: bool | None = None
    """Backup state the assertion just accepted reported."""

    last_used_at: datetime | None = None
    """When the assertion was accepted."""

    label: str | None = None
    """New label."""

    is_active: bool | None = None
    """Whether the passkey may still be used."""


class ReadWebAuthnCredential(
    ReadDocument,
    WebAuthnCredentialImmutableFields,
    WebAuthnCredentialMutableFields,
    IsActiveMixin,
):
    """Read passkey model."""
