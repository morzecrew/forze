"""How long a recorded durable run waits to start: a ``LISTEN`` wake against a fast sweep.

The recovery loop claims due runs by sweeping. Without a wake, a run waits for the sweep
to wake up: half the interval on average for runs that arrive at random, and most of it
here, where each run is recorded a fraction of a second after the sweep that ran the one
before. The baseline is a 1 s sweep (a deployment that cut the 30 s default to start runs
sooner, paying a claim query a second per worker); the wake keeps the 30 s default and
starts each run when its enqueue commits.

Measured from the enqueue call to the body's first line, one run at a time.
"""

from __future__ import annotations

import asyncio
import statistics
import time
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

pytest.importorskip("psycopg")

from forze.application.execution import DepsRegistry, ExecutionContext, ExecutionRuntime
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    durable_recovery_background_lifecycle_step,
)
from forze_postgres import PostgresDepsModule
from forze_postgres.adapters.durable import PostgresDurableRunWakes
from forze_postgres.execution.deps.configs import (
    PostgresDurableRunConfig,
    PostgresDurableStepConfig,
)
from forze_postgres.kernel.client.client import PostgresClient
from tests.support.durable_schema import create_durable_table

# ----------------------- #

_RUNS = 20
_GAPS = (0.05, 0.13, 0.31, 0.07, 0.23)
"""Seconds between runs, cycled."""


def _dsn(container: Any) -> str:
    return container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")


async def _latencies(pg_client: PostgresClient, container: Any, *, wake: bool) -> list[float]:
    run_table = f"perf_durable_run_{uuid4().hex[:8]}"
    step_table = f"perf_durable_step_{uuid4().hex[:8]}"
    channel = f"perf_wake_{uuid4().hex[:8]}"
    await create_durable_table(pg_client, "run", "public", run_table)
    await create_durable_table(pg_client, "step", "public", step_table)

    started: dict[str, float] = {}
    seen = asyncio.Queue[None]()

    async def body(ctx: ExecutionContext, input_json: dict[str, Any] | None) -> None:
        assert input_json is not None
        started[input_json["n"]] = time.perf_counter()
        seen.put_nowait(None)

    registry = DurableFunctionRegistry()
    registry.register("measured", body)
    runner = DurableFunctionRunner(registry=registry)
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            PostgresDepsModule(
                client=pg_client,
                durable_run=PostgresDurableRunConfig(
                    relation=("public", run_table), wake_channel=channel if wake else None
                ),
                durable_step=PostgresDurableStepConfig(relation=("public", step_table)),
            )
        ).freeze()
    )
    step = durable_recovery_background_lifecycle_step(
        runner=runner,
        interval=timedelta(seconds=30 if wake else 1),
        jitter=0.0,
        wake=PostgresDurableRunWakes(dsn=_dsn(container), channel=channel) if wake else None,
    )
    latencies: list[float] = []

    async with runtime.scope():
        ctx = runtime.get_context()
        await step.startup(ctx)

        try:
            await asyncio.sleep(0.5)

            for n in range(_RUNS):
                # Read before the call: a woken worker may start the body before it returns.
                recorded = time.perf_counter()
                await runner.enqueue(ctx, "measured", {"n": str(n)})
                await asyncio.wait_for(seen.get(), timeout=10)
                latencies.append(started[str(n)] - recorded)
                await asyncio.sleep(_GAPS[n % len(_GAPS)])

        finally:
            await step.shutdown(ctx)

    return latencies


def _summary(values: list[float]) -> str:
    ordered = sorted(values)
    p95 = ordered[int(len(ordered) * 0.95) - 1]

    return (
        f"p50={statistics.median(ordered) * 1000:.1f}ms p95={p95 * 1000:.1f}ms "
        f"max={ordered[-1] * 1000:.1f}ms"
    )


@pytest.mark.perf
async def test_a_wake_starts_a_run_sooner_than_a_one_second_sweep(
    pg_client: PostgresClient, postgres_container: Any
) -> None:
    swept = await _latencies(pg_client, postgres_container, wake=False)
    woken = await _latencies(pg_client, postgres_container, wake=True)

    print(
        f"\n[durable wake perf] runs={_RUNS}  sweep 1s: {_summary(swept)}  "
        f"wake, sweep 30s: {_summary(woken)}"
    )

    # A 1 s sweep waits half a second on average; a wake waits for one round trip.
    assert statistics.median(woken) < statistics.median(swept) / 5
    assert max(woken) < 0.5
