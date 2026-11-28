"""Postgres distributed lock dep factory."""

from __future__ import annotations

from typing import TYPE_CHECKING, final

import attrs

from ....adapters.dlock import PostgresDistributedLockAdapter
from ..configs.dlock import PostgresDistributedLockConfig
from ..keys import PostgresClientDepKey

if TYPE_CHECKING:
    from forze.application.contracts.dlock import DistributedLockSpec
    from forze.application.execution.context import ExecutionContext

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurablePostgresDistributedLock:
    """Build a :class:`PostgresDistributedLockAdapter` for a lock spec route.

    Registered under both the query and the command key, so the two ports of one route
    read and write the same rows.
    """

    config: PostgresDistributedLockConfig
    """Postgres-specific configuration for the route."""

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: DistributedLockSpec,
    ) -> PostgresDistributedLockAdapter:
        return PostgresDistributedLockAdapter(
            client=ctx.deps.provide(PostgresClientDepKey),
            config=self.config,
            spec=spec,
            tenant_aware=self.config.tenant_aware,
            tenant_provider=ctx.inv_ctx.get_tenant,
        )
