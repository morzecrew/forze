"""Request/response DTOs for the crypto migration operations."""

from datetime import datetime
from typing import Literal

from pydantic import Field

from forze.application.contracts.crypto import FindingStatus
from forze.domain.models import BaseDTO

# ----------------------- #

MigrationReason = Literal["rotation", "compromise"]
"""Why the migration runs (row 1 / §5.8)."""


# ....................... #


class CryptoMigrationPlanRequestDTO(BaseDTO):
    reason: MigrationReason = "rotation"
    surfaces: list[str] | None = None
    """Only plan these surfaces; ``None`` plans every configured surface."""


class CryptoMigrationPreconditionDTO(BaseDTO):
    name: str
    status: Literal["pass", "fail", "unknown"]
    message: str | None = None


class CryptoMigrationSurfacePlanDTO(BaseDTO):
    name: str
    surface_class: Literal["rewrite", "expiry", "no_path"]
    owner: str | None = None
    count: int | None = None
    horizon: datetime | None = None
    finding_status: FindingStatus | None = None


class CryptoMigrationPlanDTO(BaseDTO):
    target_suites: list[str]
    target_key_id: str
    surfaces: list[CryptoMigrationSurfacePlanDTO]
    preconditions: list[CryptoMigrationPreconditionDTO] = Field(default_factory=list)
    notice: str | None = None


# ....................... #


class CryptoMigrationStartRequestDTO(BaseDTO):
    migration_id: str
    reason: MigrationReason = "rotation"
    surfaces: list[str] | None = None
    redeploy_attested_at: datetime | None = None
    """Compromise mode: when an operator attests a redeploy emptied every replica's cache."""


class CryptoMigrationStatusRequestDTO(BaseDTO):
    migration_id: str


class CryptoMigrationUnreadableDTO(BaseDTO):
    id: str | None = None
    code: str


class CryptoMigrationSurfaceStatusDTO(BaseDTO):
    name: str
    surface_class: Literal["rewrite", "expiry", "no_path"]
    done: bool = False
    checkpoint: str | None = None
    rewritten: int = 0
    skipped_missing: int = 0
    contended: int = 0
    unchanged: int = 0
    superseded: int = 0
    unreadable_items: list[CryptoMigrationUnreadableDTO] = Field(default_factory=list)


class CryptoMigrationStatusDTO(BaseDTO):
    migration_id: str
    status: str
    reason: str
    target_suite: str | None = None
    target_key_id: str | None = None
    compromised_key_id: str | None = None
    surfaces: list[CryptoMigrationSurfaceStatusDTO] = Field(default_factory=list)
    report_text: str | None = None
    error: str | None = None
    durable_run_id: str | None = None
    redeploy_attested_at: datetime | None = None
    notice: str | None = None


# ....................... #


class CryptoMigrationNoPathExceptionDTO(BaseDTO):
    surface: str
    owner: str
    allowed_until: datetime


class CryptoMigrationVerifyRequestDTO(BaseDTO):
    migration_id: str | None = None
    reason: MigrationReason = "rotation"
    surfaces: list[str] | None = None
    no_path_exceptions: list[CryptoMigrationNoPathExceptionDTO] = Field(default_factory=list)


class CryptoMigrationEnvelopeCountDTO(BaseDTO):
    suite: str | None = None
    key_id: str
    key_version: str | None = None
    count: int


class CryptoMigrationVerifySurfaceDTO(BaseDTO):
    name: str
    surface_class: Literal["rewrite", "expiry", "no_path"]
    verifier: Literal["verify_documents", "verify_objects", "verify_sqlite", "none"] = "none"
    passed: bool
    failures: list[str] = Field(default_factory=list)
    envelopes: list[CryptoMigrationEnvelopeCountDTO] = Field(default_factory=list)
    read: int = 0
    new: int = 0
    gone: int = 0
    unread: list[str] = Field(default_factory=list)
    unreadable_items: list[CryptoMigrationUnreadableDTO] = Field(default_factory=list)
    plaintext: int = 0
    plaintext_items: list[CryptoMigrationUnreadableDTO] = Field(default_factory=list)
    off_target: int = 0
    unobserved: int = 0
    synthetic: bool = False


class CryptoMigrationVerifyDTO(BaseDTO):
    passed: bool
    synthetic: bool = False
    scope: Literal["selected"] = "selected"
    """The verdict covers only the surfaces selected by the request, never the deployment."""
    surfaces: list[CryptoMigrationVerifySurfaceDTO]
    notice: str | None = None
    summary: str = (
        "Verify speaks only for the deployment's own surfaces; archives, exports and "
        "third-party copies are not seen."
    )
