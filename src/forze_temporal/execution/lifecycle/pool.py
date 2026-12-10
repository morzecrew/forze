"""Temporal client pool lifecycle hooks and step factories."""

from collections.abc import Mapping
from typing import Any, cast, final

import attrs

from forze.application.contracts.crypto import KeyringDepKey
from forze.application.contracts.deps import DepKey
from forze.application.contracts.durable.workflow import (
    DurableWorkflowInvokeSpec,
    DurableWorkflowSpec,
)
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.tenancy import require_tenant_global
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution.context import ExecutionContext
from forze.application.execution.lifecycle.builtin import (
    ClientShutdownHook,
    routed_client_lifecycle_step,
)
from forze.base.exceptions import exc

from ...adapters.schedule import TemporalWorkflowScheduleCommandAdapter
from ...kernel.client import RoutedTemporalClient, TemporalClient, TemporalConfig
from ...kernel.crypto import encrypting_data_converter
from ..deps import TemporalClientDepKey
from ..deps.configs import TemporalWorkflowConfig
from ..deps.keys import TemporalScheduleBootstrapDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TemporalStartupHook(LifecycleHook):
    """Startup hook that initializes the Temporal client from the deps container."""

    host: str
    """Connection host for the Temporal server."""

    config: TemporalConfig = attrs.field(factory=TemporalConfig, repr=False)
    """Configuration for the Temporal client."""

    bootstrap_schedules: bool = True
    """Whether to upsert declarative schedules after the client connects."""

    workflow_configs: Mapping[str, TemporalWorkflowConfig] | None = attrs.field(
        default=None,
        repr=False,
    )
    """Workflow route configs keyed by workflow name (for schedule bootstrap)."""

    step_id: str = "temporal_lifecycle"
    """The step's id; the leg is judged under ``forze_temporal:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        temporal_client = cast(TemporalClient, ctx.deps.provide(TemporalClientDepKey))
        await temporal_client.initialize(
            self.host,
            config=self._resolved_config(ctx),
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_temporal:{self.step_id}",
        )

        if self.bootstrap_schedules:
            await _bootstrap_schedules(ctx, workflow_configs=self.workflow_configs)

    def _resolved_config(self, ctx: ExecutionContext) -> TemporalConfig:
        """Compose payload encryption onto the config when opted in (fail-closed)."""

        if not self.config.encrypt_payloads:
            return self.config

        if not ctx.deps.exists(KeyringDepKey):
            raise exc.configuration(
                "TemporalConfig(encrypt_payloads=True) but no keyring is wired to seal "
                "payloads. Register a CryptoDepsModule or set encrypt_payloads=False.",
                code="core.temporal.encryption_wiring",
            )

        # ``get_tenant`` reads a per-request ContextVar; under the warm scope a long-lived
        # Temporal client reuses this context, so encode resolves the calling request's
        # tenant for per-tenant keys (decode needs none — the envelope self-describes).
        converter = encrypting_data_converter(
            ctx.deps.provide(KeyringDepKey),
            tenant_provider=ctx.inv_ctx.get_tenant,
            base=self.config.data_converter,
        )

        return attrs.evolve(self.config, data_converter=converter)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TemporalShutdownHook(ClientShutdownHook):
    """Shutdown hook that releases the Temporal client reference."""

    dep_key: DepKey[Any] = attrs.field(default=TemporalClientDepKey, init=False)


# ....................... #


async def _bootstrap_schedules(
    ctx: ExecutionContext,
    *,
    workflow_configs: Mapping[str, TemporalWorkflowConfig] | None,
) -> None:
    """Upsert declarative schedules registered on the deps container.

    Runs at startup, with no tenant bound, so a schedule whose workflow config is
    ``tenant_aware``, or whose client is routed per tenant, is refused as a
    ``configuration`` error (``tenant_global_required``).
    """

    if not ctx.deps.exists(TemporalScheduleBootstrapDepKey):
        return

    bootstraps = ctx.deps.provide(TemporalScheduleBootstrapDepKey)

    if not bootstraps:
        return

    if workflow_configs is None:
        raise exc.internal(
            "Temporal schedule bootstrap requires workflow_configs on the lifecycle hook",
        )

    client = ctx.deps.provide(TemporalClientDepKey)

    for bootstrap in bootstraps:
        config = workflow_configs.get(bootstrap.workflow_name)

        if config is None:
            raise exc.internal(
                f"No Temporal workflow config for schedule bootstrap {bootstrap.workflow_name!r}",
            )

        spec = DurableWorkflowSpec[Any, Any](
            name=bootstrap.workflow_name,
            run=DurableWorkflowInvokeSpec(
                args_type=cast(type[Any], type(bootstrap.default_args)),  # type: ignore[redundant-cast]
                return_type=None,
            ),
        )

        adapter = TemporalWorkflowScheduleCommandAdapter(
            client=client,
            queue=config.queue,
            spec=spec,
            tenant_aware=config.tenant_aware,
            tenant_provider=ctx.inv_ctx.get_tenant,
        )
        # Bootstrapped at startup, with no tenant bound.
        require_tenant_global(
            adapter, what=f"Temporal schedule bootstrap {bootstrap.schedule_id!r}"
        )

        await adapter.upsert(
            bootstrap.schedule_id,
            bootstrap.default_args,
            bootstrap.timing,
            workflow_id_base=bootstrap.workflow_id_base,
            trigger_immediately=bootstrap.trigger_immediately,
            note=bootstrap.note,
        )


# ....................... #


def temporal_lifecycle_step(
    name: str = "temporal_lifecycle",
    *,
    host: str,
    config: TemporalConfig = TemporalConfig(),
    bootstrap_schedules: bool = True,
    workflow_configs: Mapping[str, TemporalWorkflowConfig] | None = None,
) -> LifecycleStep:
    """Build a lifecycle step for Temporal client init and shutdown."""
    startup_hook = TemporalStartupHook(
        host=host,
        config=config,
        bootstrap_schedules=bootstrap_schedules,
        workflow_configs=workflow_configs,
        step_id=name,
    )

    return LifecycleStep(
        id=name,
        startup=startup_hook,
        shutdown=TemporalShutdownHook(),
    )


# ....................... #


def routed_temporal_lifecycle_step(
    name: str = "routed_temporal_lifecycle",
    *,
    client: RoutedTemporalClient,
    bootstrap_schedules: bool = True,
    workflow_configs: Mapping[str, TemporalWorkflowConfig] | None = None,
) -> LifecycleStep:
    """Lifecycle for :class:`RoutedTemporalClient` registered as :data:`TemporalClientDepKey`.

    Do not combine with :func:`temporal_lifecycle_step` on the same instance.
    """

    base = routed_client_lifecycle_step(name, client=client)

    if not bootstrap_schedules:
        return base

    @final
    @attrs.define(slots=True, frozen=True, kw_only=True)
    class _RoutedTemporalStartupHook(LifecycleHook):
        async def __call__(self, ctx: ExecutionContext) -> None:
            # The routed step's own startup, which hands the client the scope's guard.
            await base.startup(ctx)
            await _bootstrap_schedules(ctx, workflow_configs=workflow_configs)

    return LifecycleStep(
        id=name,
        startup=_RoutedTemporalStartupHook(),
        shutdown=base.shutdown,
    )
