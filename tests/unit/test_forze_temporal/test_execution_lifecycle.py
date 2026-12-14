"""Unit tests for Temporal execution lifecycle and deps wiring."""

from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("temporalio")

from forze.application.contracts.durable.workflow import (
    DurableWorkflowCommandDepKey,
    DurableWorkflowQueryDepKey,
    DurableWorkflowScheduleCommandDepKey,
    DurableWorkflowScheduleQueryDepKey,
)
from forze.application.contracts.transport import DEFAULT_TRANSPORT_GUARD
from forze.application.execution import ExecutionContext
from forze_temporal.execution.deps import TemporalClientDepKey, TemporalDepsModule
from forze_temporal.execution.lifecycle import (
    TemporalShutdownHook,
    TemporalStartupHook,
    temporal_lifecycle_step,
)
from forze_temporal.kernel.client import TemporalClient, TemporalConfig


@pytest.mark.asyncio
async def test_temporal_startup_hook_initializes_client() -> None:
    client = MagicMock(spec=TemporalClient)
    client.initialize = AsyncMock()

    hook = TemporalStartupHook(
        host="localhost:7233",
        config=TemporalConfig(namespace="default"),
        bootstrap_schedules=False,
    )
    ctx = MagicMock(spec=ExecutionContext)
    ctx.deps.provide = MagicMock(return_value=client)
    ctx.deps.exists = MagicMock(return_value=False)

    await hook(ctx)

    ctx.deps.provide.assert_called_once_with(TemporalClientDepKey)
    client.initialize.assert_awaited_once_with(
        "localhost:7233",
        config=hook.config,
        transport_guard=DEFAULT_TRANSPORT_GUARD,
        transport_target="forze_temporal:temporal_lifecycle",
    )


def test_temporal_lifecycle_step_exposes_startup_and_shutdown() -> None:
    step = temporal_lifecycle_step(host="127.0.0.1:7233", name="t1")
    assert step.id == "t1"
    assert step.startup is not None
    assert isinstance(step.startup, TemporalStartupHook)
    assert step.startup.host == "127.0.0.1:7233"
    assert isinstance(step.shutdown, TemporalShutdownHook)


@pytest.mark.asyncio
async def test_temporal_shutdown_hook_closes_client() -> None:
    client = MagicMock(spec=TemporalClient)
    client.close = AsyncMock(return_value=None)
    ctx = MagicMock(spec=ExecutionContext)
    ctx.deps.provide = MagicMock(return_value=client)

    await TemporalShutdownHook()(ctx)

    ctx.deps.provide.assert_called_once_with(TemporalClientDepKey)
    client.close.assert_awaited_once()


def test_temporal_deps_module_registers_client_and_empty_workflow_routes() -> None:
    client = TemporalClient()
    module = TemporalDepsModule(client=client)

    deps = module()

    assert deps.plain_deps[TemporalClientDepKey] is client
    assert DurableWorkflowCommandDepKey not in (deps.routed_deps or {})
    assert DurableWorkflowQueryDepKey not in (deps.routed_deps or {})


def test_temporal_deps_module_merges_workflow_configs() -> None:
    from forze_temporal.execution.deps.configs import TemporalWorkflowConfig

    client = TemporalClient()
    wf_cfg = TemporalWorkflowConfig(queue="q1", tenant_aware=True)
    module = TemporalDepsModule(
        client=client,
        workflows={"MyWorkflow": wf_cfg},
    )

    deps = module()
    routed_deps = deps.routed_deps or {}

    assert DurableWorkflowCommandDepKey in routed_deps
    assert DurableWorkflowQueryDepKey in routed_deps
    assert DurableWorkflowScheduleCommandDepKey in routed_deps
    assert DurableWorkflowScheduleQueryDepKey in routed_deps
    assert "MyWorkflow" in routed_deps[DurableWorkflowCommandDepKey]
    assert "MyWorkflow" in routed_deps[DurableWorkflowQueryDepKey]
    assert "MyWorkflow" in routed_deps[DurableWorkflowScheduleCommandDepKey]
    assert "MyWorkflow" in routed_deps[DurableWorkflowScheduleQueryDepKey]
