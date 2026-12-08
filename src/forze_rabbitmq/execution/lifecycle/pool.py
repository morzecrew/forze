"""RabbitMQ client pool lifecycle hooks and step factories."""

from typing import Any, cast, final

import attrs
from pydantic import SecretStr

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution.context import ExecutionContext
from forze.application.execution.lifecycle.builtin import (
    ClientShutdownHook,
)
from forze.base.serialization.pydantic import pydantic_secret_converter

from ...kernel.client import RabbitMQClient, RabbitMQConfig
from ..deps import RabbitMQClientDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class RabbitMQStartupHook(LifecycleHook):
    """Startup hook that initializes the RabbitMQ client from the deps container."""

    dsn: SecretStr = attrs.field(converter=pydantic_secret_converter, repr=False)
    config: RabbitMQConfig = attrs.field(factory=RabbitMQConfig, repr=False)

    step_id: str = "rabbitmq_lifecycle"
    """The step's id; the leg is judged under ``forze_rabbitmq:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        rabbitmq_client = cast(RabbitMQClient, ctx.deps.provide(RabbitMQClientDepKey))
        await rabbitmq_client.initialize(
            self.dsn,
            config=self.config,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_rabbitmq:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class RabbitMQShutdownHook(ClientShutdownHook):
    """Shutdown hook that closes the RabbitMQ connection."""

    dep_key: DepKey[Any] = attrs.field(default=RabbitMQClientDepKey, init=False)


# ....................... #


def rabbitmq_lifecycle_step(
    name: str = "rabbitmq_lifecycle",
    *,
    dsn: str | SecretStr,
    config: RabbitMQConfig = RabbitMQConfig(),
) -> LifecycleStep:
    """Build a lifecycle step for RabbitMQ client init and shutdown."""
    startup_hook = RabbitMQStartupHook(dsn=dsn, config=config, step_id=name)
    shutdown_hook = RabbitMQShutdownHook()

    return LifecycleStep(id=name, startup=startup_hook, shutdown=shutdown_hook)
