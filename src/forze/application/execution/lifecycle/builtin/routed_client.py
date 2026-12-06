from collections.abc import Awaitable
from typing import TYPE_CHECKING, Protocol, final

import attrs

from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.tenancy.routed_client_base import RoutedTenantClientBase
from forze.application.contracts.transport import transport_guard_of

if TYPE_CHECKING:
    from forze.application.execution.context import ExecutionContext

# ----------------------- #


class RoutedClientLifecycle(Protocol):
    """Protocol for tenant-routed clients with explicit startup and shutdown."""

    def startup(self) -> Awaitable[None]: ...

    def close(self) -> Awaitable[None]: ...


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _RoutedClientStartupHook(LifecycleHook):
    client: RoutedClientLifecycle
    step_id: str

    # ....................... #

    async def __call__(self, ctx: "ExecutionContext") -> None:
        client = self.client

        if isinstance(client, RoutedTenantClientBase):
            # The guard every tenant's leg is admitted with when its client is built.
            await client.startup(
                transport_guard=transport_guard_of(ctx.deps),
                transport_target=f"{type(client).__module__.split('.')[0]}:{self.step_id}",
            )

        else:
            await client.startup()


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _RoutedClientShutdownHook(LifecycleHook):
    client: RoutedClientLifecycle

    # ....................... #

    async def __call__(self, ctx: "ExecutionContext") -> None:
        await self.client.close()


# ....................... #


def routed_client_lifecycle_step(
    name: str,
    *,
    client: RoutedClientLifecycle,
) -> LifecycleStep:
    """Build startup/shutdown hooks for a tenant-routed client."""

    return LifecycleStep(
        id=name,
        startup=_RoutedClientStartupHook(client=client, step_id=name),
        shutdown=_RoutedClientShutdownHook(client=client),
    )
