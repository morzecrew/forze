"""Redis client pool lifecycle hooks and step factories."""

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

from ...kernel.client import RedisClient, RedisConfig
from ..deps import RedisClientDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class RedisStartupHook(LifecycleHook):
    """Startup hook that initializes the Redis client from the deps container.

    Resolves :data:`RedisClientDepKey` and calls :meth:`RedisClient.initialize`
    with the DSN and config. The client must be registered before startup runs.
    """

    dsn: SecretStr = attrs.field(converter=pydantic_secret_converter, repr=False)
    """Connection DSN or URL for the Redis instance."""

    config: RedisConfig = attrs.field(factory=RedisConfig, repr=False)
    """Connection pool configuration for the client."""

    step_id: str = "redis_lifecycle"
    """The step's id; the leg is judged under ``forze_redis:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        redis_client = cast(RedisClient, ctx.deps.provide(RedisClientDepKey))
        await redis_client.initialize(
            self.dsn,
            config=self.config,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_redis:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class RedisShutdownHook(ClientShutdownHook):
    """Shutdown hook that closes the Redis client connection pool.

    Resolves :data:`RedisClientDepKey` and calls :meth:`RedisClient.close`.
    """

    dep_key: DepKey[Any] = attrs.field(default=RedisClientDepKey, init=False)


# ....................... #


def redis_lifecycle_step(
    name: str = "redis_lifecycle",
    *,
    dsn: str | SecretStr,
    config: RedisConfig = RedisConfig(),
) -> LifecycleStep:
    """Build a lifecycle step for Redis client init and shutdown.

    :param name: Step name for collision detection.
    :param dsn: Connection DSN or URL.
    :param config: Pool configuration.
    :returns: Lifecycle step with startup and shutdown hooks.
    """
    startup_hook = RedisStartupHook(dsn=dsn, config=config, step_id=name)
    shutdown_hook = RedisShutdownHook()

    return LifecycleStep(id=name, startup=startup_hook, shutdown=shutdown_hook)
