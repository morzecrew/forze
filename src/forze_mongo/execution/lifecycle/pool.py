"""Mongo client pool lifecycle hooks and step factories."""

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

from ...kernel.client import MongoClient, MongoConfig
from ..deps import MongoClientDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MongoStartupHook(LifecycleHook):
    """Startup hook that initializes the Mongo client from the deps container."""

    uri: SecretStr = attrs.field(converter=pydantic_secret_converter, repr=False)
    """Connection URI for the Mongo database."""

    db_name: str
    """Database name passed to :meth:`MongoClient.initialize`."""

    config: MongoConfig = attrs.field(factory=MongoConfig, repr=False)
    """Pool configuration for the client."""

    step_id: str = "mongo_lifecycle"
    """The step's id; the leg is judged under ``forze_mongo:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        mongo_client = cast(MongoClient, ctx.deps.provide(MongoClientDepKey))
        await mongo_client.initialize(
            self.uri,
            db_name=self.db_name,
            config=self.config,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_mongo:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MongoShutdownHook(ClientShutdownHook):
    """Shutdown hook that closes the Mongo client."""

    dep_key: DepKey[Any] = attrs.field(default=MongoClientDepKey, init=False)


# ....................... #


def mongo_lifecycle_step(
    name: str = "mongo_lifecycle",
    *,
    uri: str | SecretStr,
    db_name: str,
    config: MongoConfig = MongoConfig(),
) -> LifecycleStep:
    """Build a lifecycle step for Mongo client init and shutdown."""
    startup_hook = MongoStartupHook(uri=uri, db_name=db_name, config=config, step_id=name)
    shutdown_hook = MongoShutdownHook()

    return LifecycleStep(id=name, startup=startup_hook, shutdown=shutdown_hook)
