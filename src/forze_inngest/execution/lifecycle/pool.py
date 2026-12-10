"""Inngest client lifecycle hooks and step factories."""

from typing import final

import attrs

from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution import ExecutionContext

from ...kernel.client import InngestClient

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class InngestStartupHook(LifecycleHook):
    """Startup hook that validates the Inngest client is registered and judges its legs."""

    step_id: str = "inngest_lifecycle"
    """The step's id; the legs are judged under ``forze_inngest:<step_id>``."""

    async def __call__(self, ctx: ExecutionContext) -> None:
        from ..deps import InngestClientDepKey

        client = ctx.deps.provide(InngestClientDepKey)

        if isinstance(client, InngestClient):
            await client.initialize(
                transport_guard=transport_guard_of(ctx.deps),
                transport_target=f"forze_inngest:{self.step_id}",
            )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class InngestShutdownHook(LifecycleHook):
    """Shutdown hook (no-op; Inngest SDK client needs no explicit teardown)."""

    async def __call__(self, _ctx: ExecutionContext) -> None:
        return


# ....................... #


def inngest_lifecycle_step(name: str = "inngest_lifecycle") -> LifecycleStep:
    """Build a lifecycle step for Inngest client registration checks."""

    return LifecycleStep(
        id=name,
        startup=InngestStartupHook(step_id=name),
        shutdown=InngestShutdownHook(),
    )
