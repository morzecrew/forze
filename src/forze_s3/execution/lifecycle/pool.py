"""S3 client pool lifecycle hooks and step factories."""

from collections.abc import Sequence
from typing import Any, Final, cast, final

import attrs
from pydantic import SecretStr

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.tenancy import require_tenant_global
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution.context import ExecutionContext
from forze.application.execution.lifecycle.builtin import (
    ClientShutdownHook,
)
from forze.base.exceptions import exc
from forze.base.serialization.pydantic import pydantic_secret_converter

from ...kernel.client import DeferredS3Client, S3Client, S3Config
from ..deps import S3ClientDepKey

# ----------------------- #

S3_CLIENT_CAPABILITY: Final = "s3.client"
"""Capability :func:`s3_lifecycle_step` provides: the S3 client is initialized."""

# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class S3StartupHook(LifecycleHook):
    """Startup hook that initializes the S3 client from the deps container.

    Resolves :data:`S3ClientDepKey` (or takes :attr:`client` when set) and calls
    :meth:`S3Client.initialize` with endpoint and credentials. A resolved client must be
    registered before startup runs.
    """

    endpoint: str
    """S3-compatible endpoint URL."""

    access_key_id: str | None = attrs.field(default=None, repr=False)
    """Access key for authentication; ``None`` defers to the default
    botocore credential chain."""

    secret_access_key: SecretStr | None = attrs.field(
        default=None,
        converter=attrs.converters.optional(pydantic_secret_converter),
        repr=False,
    )
    """Secret key for authentication; ``None`` defers to the default
    botocore credential chain."""

    session_token: SecretStr | None = attrs.field(
        default=None,
        converter=attrs.converters.optional(pydantic_secret_converter),
        repr=False,
    )
    """Session token of a temporary key pair; requires both keys and is not refreshed."""

    config: S3Config | None = attrs.field(default=None, repr=False)
    """Optional botocore config for retries, timeouts, etc."""

    client: S3Client | None = attrs.field(default=None, repr=False)
    """The instance to initialize, such as a storage's own client; ``None`` resolves
    :data:`S3ClientDepKey`."""

    step_id: str = "s3_lifecycle"
    """The step's id; the leg is judged under ``forze_s3:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        s3_client = self.client

        if s3_client is None:
            s3_client = cast(S3Client, ctx.deps.provide(S3ClientDepKey))

        await s3_client.initialize(
            self.endpoint,
            self.access_key_id,
            self.secret_access_key,
            config=self.config,
            session_token=self.session_token,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_s3:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class S3ShutdownHook(ClientShutdownHook):
    """Shutdown hook that closes the S3 client session.

    Resolves :data:`S3ClientDepKey` (or takes :attr:`client` when set) and awaits
    :meth:`S3Client.close`.
    """

    dep_key: DepKey[Any] = attrs.field(default=S3ClientDepKey, init=False)

    client: S3Client | None = attrs.field(default=None, repr=False)
    """The instance to close; ``None`` resolves :data:`S3ClientDepKey`."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        if self.client is None:
            await super().__call__(ctx)

        else:
            await self.client.close()


# ....................... #


def s3_lifecycle_step(
    name: str = "s3_lifecycle",
    *,
    endpoint: str,
    access_key_id: str | None = None,
    secret_access_key: str | SecretStr | None = None,
    session_token: str | SecretStr | None = None,
    config: S3Config | None = None,
    client: S3Client | None = None,
) -> LifecycleStep:
    """Build a lifecycle step for S3 client init and shutdown.

    :param name: Step name for collision detection.
    :param endpoint: S3-compatible endpoint URL.
    :param access_key_id: Access key for authentication, or ``None`` to
        defer to botocore's default credential chain.
    :param secret_access_key: Secret key for authentication, or ``None`` to
        defer to the chain.
    :param session_token: Session token of a temporary key pair, or ``None``.
        Requires both keys, and is not refreshed: once it expires, calls fail with
        the store's ``ExpiredToken``.
    :param config: Optional botocore config.
    :param client: The instance to initialize and close, such as a second endpoint's
        storage client; ``None`` uses the one registered under :data:`S3ClientDepKey`. A
        step for a named instance provides no capability, so it can sit beside the step for
        the registered one.
    :returns: Lifecycle step with startup and shutdown hooks.
    """
    startup_hook = S3StartupHook(
        endpoint=endpoint,
        access_key_id=access_key_id,
        secret_access_key=secret_access_key,
        session_token=session_token,
        config=config,
        client=client,
        step_id=name,
    )
    shutdown_hook = S3ShutdownHook(client=client)
    return LifecycleStep(
        id=name,
        startup=startup_hook,
        shutdown=shutdown_hook,
        provides=(S3_CLIENT_CAPABILITY,) if client is None else (),
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class S3BucketStartupHook(LifecycleHook):
    """Startup hook creating each configured bucket that does not exist yet."""

    buckets: tuple[str, ...]
    """Bucket names to ensure, in order."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        s3_client = ctx.deps.provide(S3ClientDepKey)
        # Startup binds no tenant, so a client routed per tenant has nothing to route by.
        require_tenant_global(s3_client, what="The S3 bucket step")

        # Nor does it have credentials for a client that gets them at runtime.
        if isinstance(s3_client, DeferredS3Client):
            raise exc.configuration(
                "The S3 bucket step runs at startup, before a DeferredS3Client has "
                "credentials. Its buckets are created on first write.",
            )

        async with s3_client.client():
            for bucket in self.buckets:
                await s3_client.ensure_bucket(bucket)


# ....................... #


def s3_bucket_lifecycle_step(
    name: str = "s3_buckets",
    *,
    buckets: Sequence[str],
) -> LifecycleStep:
    """Build a startup step that creates the app's buckets when they are missing.

    Runs after :func:`s3_lifecycle_step` (it requires :data:`S3_CLIENT_CAPABILITY`) and is
    idempotent: an existing bucket is left as it is. A bucket that cannot be created fails
    startup, since nothing could be stored in it. It creates shared infrastructure, so under a
    ``FLEET`` profile wrap it with a singleton lifecycle step. It needs a plain
    :class:`S3Client`: a tenant-routed client has no tenant at startup, so its buckets are
    created on first write, and the step fails startup over one with a ``configuration``
    error (``tenant_global_required``). A :class:`DeferredS3Client` has no credentials at
    startup and is refused the same way.

    :param name: Step name for collision detection.
    :param buckets: Bucket names to ensure.
    :returns: Lifecycle step with a startup hook only.
    """

    # A bare string is a sequence too: it would ensure one bucket per character. Anything else
    # is read once, so a generator checked here still reaches the hook.
    names: tuple[object, ...] = () if isinstance(buckets, str) else tuple(buckets)

    if not names or any(not isinstance(b, str) or not b.strip() for b in names):
        raise exc.configuration(
            f"s3_bucket_lifecycle_step needs a non-empty list of bucket names, not {buckets!r}.",
        )

    return LifecycleStep(
        id=name,
        startup=S3BucketStartupHook(buckets=cast(tuple[str, ...], names)),
        requires=(S3_CLIENT_CAPABILITY,),
        mutates_shared_state=True,
    )
