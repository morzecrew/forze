"""Wiring for the directory store: route config, port factory, deps module, lifecycle step."""

from typing import final

import attrs

from forze.application.contracts.crypto import KeyringDepKey, plaintext_gate
from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.resolution import (
    NamedResourceSpec,
    coerce_named_resource_spec,
    is_static_named_resource,
    resolve_value,
)
from forze.application.contracts.storage import StorageSpec
from forze.application.contracts.tenancy import (
    IntegrationRouteWarning,
    TenantAwareIntegrationConfig,
)
from forze.application.execution import ExecutionContext
from forze.application.integrations.storage import (
    ObjectStorageAdapter,
    ObjectStorageDepsModule,
    RoutedObjectStorageClientBase,
)
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

from ...kernel import LocalFsClient, disk
from ...kernel.client import logger

# ----------------------- #

LocalFsClientDepKey: DepKey[LocalFsClient] = DepKey("localfs_client")
"""Key the directory store's client is registered under."""

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class LocalFsStorageConfig(TenantAwareIntegrationConfig):
    """A storage route kept in a directory under the client's root."""

    bucket: NamedResourceSpec = attrs.field(converter=coerce_named_resource_spec)
    """The bucket's directory name, static or resolved per tenant; checked against S3's bucket
    naming rules before it touches the filesystem."""

    encrypt: bool = False
    """Encrypt object bytes client-side with the registered keyring, so the files hold
    ciphertext. Needs a ``KeyringDepKey`` (e.g. via ``CryptoDepsModule``)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        require_bool_flags(self, "encrypt")

        if is_static_named_resource(self.bucket):
            disk.check_bucket_name(self.bucket)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ConfigurableLocalFsStorage:
    """Builds the storage query, command and upload-session ports of one route."""

    config: LocalFsStorageConfig

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: StorageSpec) -> ObjectStorageAdapter:
        if spec.direct_transfer:
            raise exc.configuration(
                f"Storage route {str(spec.name)!r} is a directory store, which cannot serve "
                "presigned URLs or upload sessions: their bytes would have to arrive over HTTP.",
                code="localfs_direct_transfer_unsupported",
            )

        return ObjectStorageAdapter(
            client=ctx.deps.provide(LocalFsClientDepKey),
            bucket_spec=self.config.bucket,
            resolve_bucket=resolve_value,
            tenant_aware=self.config.tenant_aware,
            tenant_provider=ctx.inv_ctx.get_tenant,
            cipher=ctx.deps.provide(KeyringDepKey) if self.config.encrypt else None,
            accept=plaintext_gate(ctx.deps, f"storage:{spec.name}"),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class LocalFsDepsModule(ObjectStorageDepsModule[LocalFsClient, LocalFsStorageConfig]):
    """Registers the directory store's client and its storage routes.

    The highest tenant isolation is ``namespace``, a bucket directory per tenant: there is no
    client routed per tenant. Run :func:`localfs_lifecycle_step` so the root is checked at boot.
    """

    integration_label = "LocalFs"
    client_dep_key = LocalFsClientDepKey
    routed_client_type = RoutedObjectStorageClientBase
    route_warning = IntegrationRouteWarning[LocalFsStorageConfig](
        kind="storage",
        tenant_aware=lambda config: config.tenant_aware,
        named_fields=lambda config: [("bucket", config.bucket)],
    )
    log_warning = logger.warning
    storage_query_factory = ConfigurableLocalFsStorage
    storage_command_factory = ConfigurableLocalFsStorage
    storage_uploads_factory = ConfigurableLocalFsStorage


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _LocalFsStartupHook(LifecycleHook):
    async def __call__(self, ctx: ExecutionContext) -> None:
        await ctx.deps.provide(LocalFsClientDepKey).startup()


def localfs_lifecycle_step(name: str = "localfs_lifecycle") -> LifecycleStep:
    """A step that checks the root at startup and reaps what crashed writers left there."""

    return LifecycleStep(id=name, startup=_LocalFsStartupHook())
