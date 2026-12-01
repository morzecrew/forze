"""Second-factor documents: single-use challenges, TOTP credentials and recovery codes."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import Field

from forze.domain.models import (
    BaseDTO,
    CoreModel,
    CreateDocumentCmd,
    Document,
    ReadDocument,
)

from ..mixins import IsActiveMixin

# ----------------------- #

ChallengeKind = Literal[
    "totp_enrolment",
    "mfa_ticket",
    "webauthn_registration",
    "webauthn_login",
    "webauthn_assertion",
]
"""What a challenge row holds the server side of."""

TotpAlgorithm = Literal["SHA1", "SHA256", "SHA512"]
"""HMAC hash a TOTP credential computes its codes with."""

# ....................... #


class AuthnChallengeImmutableFields(CoreModel):
    """Immutable fields of a short-lived single-use challenge."""

    kind: ChallengeKind = Field(frozen=True)
    """What the challenge is for; a lookup for another kind finds nothing."""

    token_digest: str = Field(frozen=True)
    """Peppered HMAC digest of the challenge token; the raw token is never persisted."""

    principal_id: UUID | None = Field(frozen=True)
    """Principal the challenge belongs to; ``None`` only before any principal is known."""

    expires_at: datetime = Field(frozen=True)
    """Absolute expiration time."""

    payload: dict[str, Any] = Field(frozen=True, default_factory=dict[str, Any])
    """Small server-side state the challenge carries, such as a sealed TOTP secret."""


class AuthnChallengeMutableFields(CoreModel):
    """Mutable fields of a short-lived single-use challenge."""

    attempts: int = 0
    """Attempts claimed against the challenge."""

    used_at: datetime | None = None
    """When the challenge was consumed; ``None`` while it is live."""


class AuthnChallenge(Document, AuthnChallengeImmutableFields, AuthnChallengeMutableFields):
    """Short-lived single-use server-side state, looked up by its token's digest."""


class CreateAuthnChallengeCmd(CreateDocumentCmd, AuthnChallengeImmutableFields):
    """Create challenge command."""


class UpdateAuthnChallengeCmd(BaseDTO):
    """Update challenge command."""

    attempts: int | None = None
    """New attempt count."""

    used_at: datetime | None = None
    """Consumption time."""


class ReadAuthnChallenge(ReadDocument, AuthnChallengeImmutableFields, AuthnChallengeMutableFields):
    """Read challenge model."""


# ....................... #


class TotpCredentialImmutableFields(CoreModel):
    """Immutable fields of a confirmed TOTP credential."""

    principal_id: UUID = Field(frozen=True)
    """Principal the credential belongs to; one credential per principal."""

    secret: str = Field(frozen=True)
    """The shared secret, sealed by the keyring (``sealed:``) or, when acknowledged, in the
    clear (``plain:``)."""

    algorithm: TotpAlgorithm = Field(frozen=True)
    """HMAC hash of the codes."""

    digits: int = Field(frozen=True)
    """Code length."""

    period: int = Field(frozen=True)
    """Seconds per time step."""


class TotpCredentialMutableFields(CoreModel):
    """Mutable fields of a confirmed TOTP credential."""

    last_step: int
    """Time step of the last accepted code; a code must be for a later step."""


class TotpCredential(
    Document,
    TotpCredentialImmutableFields,
    TotpCredentialMutableFields,
    IsActiveMixin,
):
    """A principal's confirmed TOTP authenticator."""


class CreateTotpCredentialCmd(
    CreateDocumentCmd,
    TotpCredentialImmutableFields,
    TotpCredentialMutableFields,
):
    """Create TOTP credential command."""


class UpdateTotpCredentialCmd(BaseDTO):
    """Update TOTP credential command."""

    last_step: int | None = None
    """Time step of the code just accepted."""

    is_active: bool | None = None
    """Whether the credential may still be used."""


class ReadTotpCredential(
    ReadDocument,
    TotpCredentialImmutableFields,
    TotpCredentialMutableFields,
    IsActiveMixin,
):
    """Read TOTP credential model."""


# ....................... #


class RecoveryCodeEntry(CoreModel):
    """One recovery code of a set, as its keyed digest."""

    digest: str
    """Peppered HMAC digest of the normalized code."""

    used_at: datetime | None = None
    """When the code was spent; ``None`` while unused."""


class RecoveryCodeSetImmutableFields(CoreModel):
    """Immutable fields of a principal's recovery code set."""

    principal_id: UUID = Field(frozen=True)
    """Principal the set belongs to; one set per principal."""


class RecoveryCodeSetMutableFields(CoreModel):
    """Mutable fields of a principal's recovery code set."""

    codes: list[RecoveryCodeEntry]
    """The codes, used ones included."""


class RecoveryCodeSet(Document, RecoveryCodeSetImmutableFields, RecoveryCodeSetMutableFields):
    """A principal's single-use recovery codes."""


class CreateRecoveryCodeSetCmd(
    CreateDocumentCmd,
    RecoveryCodeSetImmutableFields,
    RecoveryCodeSetMutableFields,
):
    """Create recovery code set command."""


class UpdateRecoveryCodeSetCmd(BaseDTO):
    """Update recovery code set command."""

    codes: list[RecoveryCodeEntry] | None = None
    """The whole set as it should be stored."""


class ReadRecoveryCodeSet(
    ReadDocument,
    RecoveryCodeSetImmutableFields,
    RecoveryCodeSetMutableFields,
):
    """Read recovery code set model."""
