"""GCS storage dep factories."""

from typing import final

import attrs

from forze.application.contracts.crypto import TOLERATE, KeyringDepKey, plaintext_gate
from forze.application.contracts.storage import (
    StorageCommandDepPort,
    StorageQueryDepPort,
    StorageSpec,
    StorageUploadSessionDepPort,
)
from forze.application.execution import ExecutionContext
from forze.application.integrations.storage import refuse_direct_transfer_when_encrypted
from forze.application.integrations.storage.client import ObjectStorageSSE

from ....adapters import GCSStorageAdapter
from ..configs import GCSStorageConfig
from ..keys import GCSClientDepKey

# ----------------------- #


def _build_sse(config: GCSStorageConfig) -> ObjectStorageSSE | None:
    """Translate the route's GCS CMEK config to the neutral client descriptor.

    Returns ``None`` when no CMEK key is configured (Google-managed default
    encryption stays in effect — unchanged behavior).
    """

    if not config.kms_key_name:
        return None

    return ObjectStorageSSE(key_id=config.kms_key_name)


# ....................... #


def _build_adapter(
    ctx: ExecutionContext,
    config: GCSStorageConfig,
    spec: StorageSpec,
) -> GCSStorageAdapter:
    client = ctx.deps.provide(GCSClientDepKey)
    refuse_direct_transfer_when_encrypted(spec, encrypt=config.encrypt)
    cipher = ctx.deps.provide(KeyringDepKey) if config.encrypt else None

    return GCSStorageAdapter(
        client=client,
        bucket_spec=config.bucket,
        tenant_aware=config.tenant_aware,
        tenant_provider=ctx.inv_ctx.get_tenant,
        cipher=cipher,
        accept=plaintext_gate(ctx.deps, f"storage:{spec.name}") if config.encrypt else TOLERATE,
        sse=_build_sse(config),
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableGCSStorageQuery(StorageQueryDepPort):
    """Configurable GCS storage query adapter factory."""

    config: GCSStorageConfig = attrs.field(
        validator=attrs.validators.instance_of(GCSStorageConfig),
    )
    """Configuration for the storage route."""

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: StorageSpec) -> GCSStorageAdapter:
        return _build_adapter(ctx, self.config, spec)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableGCSStorageCommand(StorageCommandDepPort):
    """Configurable GCS storage command adapter factory."""

    config: GCSStorageConfig = attrs.field(
        validator=attrs.validators.instance_of(GCSStorageConfig),
    )
    """Configuration for the storage route."""

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: StorageSpec) -> GCSStorageAdapter:
        return _build_adapter(ctx, self.config, spec)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableGCSStorageUploads(StorageUploadSessionDepPort):
    """Configurable GCS storage multipart upload-session adapter factory."""

    config: GCSStorageConfig = attrs.field(
        validator=attrs.validators.instance_of(GCSStorageConfig),
    )
    """Configuration for the storage route."""

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: StorageSpec) -> GCSStorageAdapter:
        return _build_adapter(ctx, self.config, spec)
