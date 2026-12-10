"""ClickHouse client pool lifecycle hooks and step factories."""

from typing import Any, cast, final

import attrs

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution import ExecutionContext
from forze.application.execution.lifecycle.builtin import (
    ClientShutdownHook,
)

from ...kernel.client import ClickHouseClient, ClickHouseConfig
from ..deps import ClickHouseClientDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ClickHouseStartupHook(LifecycleHook):
    """Startup hook that initializes the ClickHouse client."""

    connection: ClickHouseConfig
    """Connection settings passed to :meth:`ClickHouseClient.initialize`."""

    step_id: str = "clickhouse_lifecycle"
    """The step's id; the leg is judged under ``forze_clickhouse:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        ch_client = cast(ClickHouseClient, ctx.deps.provide(ClickHouseClientDepKey))
        await ch_client.initialize(
            self.connection,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_clickhouse:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ClickHouseShutdownHook(ClientShutdownHook):
    """Shutdown hook that closes the ClickHouse client."""

    dep_key: DepKey[Any] = attrs.field(default=ClickHouseClientDepKey, init=False)


# ....................... #


def clickhouse_lifecycle_step(
    name: str = "clickhouse_lifecycle",
    *,
    connection: ClickHouseConfig,
) -> LifecycleStep:
    """Build a lifecycle step for ClickHouse client init and shutdown."""

    return LifecycleStep(
        id=name,
        startup=ClickHouseStartupHook(connection=connection, step_id=name),
        shutdown=ClickHouseShutdownHook(),
    )
