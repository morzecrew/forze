"""GCP KMS client lifecycle hooks and step factory."""

from typing import Any, cast, final

import attrs
from google.auth.credentials import Credentials

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution.context import ExecutionContext
from forze.application.execution.lifecycle.builtin import ClientShutdownHook

from ...kernel.client import GcpKmsClient, GcpKmsConfig
from ..deps import GcpKmsClientDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class GcpKmsStartupHook(LifecycleHook):
    """Startup hook that initializes the GCP KMS client from the deps container."""

    endpoint: str | None = None
    """Service address override (``host:port``); ``None`` targets real GCP. Plaintext
    only for a loopback endpoint or with :attr:`GcpKmsClient.allow_insecure_emulator`."""

    credentials: Credentials | None = attrs.field(default=None, repr=False)
    """Optional ``google.auth`` credentials; ``None`` = application-default."""

    config: GcpKmsConfig | None = attrs.field(default=None, repr=False)
    """Optional client config (e.g. request timeout)."""

    step_id: str = "gcpkms_lifecycle"
    """The step's id; the leg is judged under ``forze_kms:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        client = cast(GcpKmsClient, ctx.deps.provide(GcpKmsClientDepKey))

        await client.initialize(
            endpoint=self.endpoint,
            credentials=self.credentials,
            config=self.config,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_kms:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class GcpKmsShutdownHook(ClientShutdownHook):
    """Shutdown hook that closes the GCP KMS client."""

    dep_key: DepKey[Any] = attrs.field(default=GcpKmsClientDepKey, init=False)


# ....................... #


def gcpkms_lifecycle_step(
    name: str = "gcpkms_lifecycle",
    *,
    endpoint: str | None = None,
    credentials: Credentials | None = None,
    config: GcpKmsConfig | None = None,
) -> LifecycleStep:
    """Build a lifecycle step for GCP KMS client init and shutdown.

    :param name: Step name for collision detection.
    :param endpoint: Optional service address override (``host:port``). Plaintext only
        for a loopback endpoint or with :attr:`GcpKmsClient.allow_insecure_emulator`.
    :param credentials: Optional ``google.auth`` credentials (``None`` = ADC).
    :param config: Optional client config.
    :returns: Lifecycle step with startup and shutdown hooks.
    """

    return LifecycleStep(
        id=name,
        startup=GcpKmsStartupHook(
            step_id=name,
            endpoint=endpoint,
            credentials=credentials,
            config=config,
        ),
        shutdown=GcpKmsShutdownHook(),
    )
