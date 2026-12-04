"""Structured secret payload for per-tenant S3-compatible storage credentials."""

from pydantic import BaseModel, Field, SecretStr

# ----------------------- #


class S3RoutingCredentials(BaseModel):
    """JSON shape stored in secrets for :class:`~forze_s3.kernel.client.RoutedS3Client`.

    Use with :func:`~forze.application.contracts.secrets.resolve_structured`.

    Explicit static credentials are **required** here (unlike
    :meth:`~forze_s3.kernel.client.S3Client.initialize`, which falls back to
    botocore's default credential chain): per-tenant routing isolates tenants
    by credentials, so the process-ambient chain identity would defeat the
    purpose.
    """

    endpoint: str = Field(..., min_length=1)
    access_key_id: str = Field(..., min_length=1)
    secret_access_key: SecretStr = Field(..., min_length=1)
    session_token: SecretStr | None = None
    """Session token of a temporary key pair. A changed token reads as a rotation."""
