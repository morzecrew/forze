"""Durable wakes on Postgres: a recorded run reaches every ``LISTEN`` on the store's channel.

# covers: PostgresDurableRunWakes
# covers: PostgresDurableRunConfig.wake_channel
# covers: durable_recovery_background_lifecycle_step
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from forze.application.contracts.durable.function import DurableCoalesceDue
from forze.application.execution import DepsRegistry, ExecutionContext, ExecutionRuntime
from forze.base.exceptions import CoreException
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    durable_recovery_background_lifecycle_step,
)
from forze_postgres import PostgresDepsModule
from forze_postgres.adapters.durable import (
    PostgresDurableRunStore,
    PostgresDurableRunWakes,
    RoutedPostgresDurableRunWakes,
)
from forze_postgres.execution.deps.configs import (
    PostgresDurableRunConfig,
    PostgresDurableStepConfig,
)
from forze_postgres.kernel.client import PostgresClient, PostgresConfig, RoutedPostgresClient
from tests.support.durable_schema import create_durable_table
from tests.support.secrets_fixtures import (
    MemSecretsTenantByPath,
    tenant_holder,
    tenant_secret_ref,
)

# ----------------------- #

_QUIET = 0.3
"""Seconds a listener is given to hear something it must not."""


def _dsn(container: Any) -> str:
    return container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")


@pytest_asyncio.fixture
async def run_table(pg_client: PostgresClient) -> str:
    table = f"durable_run_{uuid4().hex[:8]}"
    await create_durable_table(pg_client, "run", "public", table)
    return table


@pytest.fixture
def channel() -> str:
    return f"durable_wake_{uuid4().hex[:8]}"


@pytest.fixture
def store(pg_client: PostgresClient, run_table: str, channel: str) -> PostgresDurableRunStore:
    return PostgresDurableRunStore(
        client=pg_client,
        config=PostgresDurableRunConfig(relation=("public", run_table), wake_channel=channel),
    )


@pytest_asyncio.fixture
async def heard(postgres_container: Any, channel: str) -> AsyncIterator[asyncio.Queue[str | None]]:
    """What a listener on *channel* hears, once it is listening."""

    queue: asyncio.Queue[str | None] = asyncio.Queue()
    wakes = PostgresDurableRunWakes(dsn=_dsn(postgres_container), channel=channel)
    task = asyncio.create_task(wakes.listen(queue.put_nowait))

    try:
        assert await asyncio.wait_for(queue.get(), timeout=10) is None

        yield queue

    finally:
        # Also when the listener never came up, so its connection does not outlive the test.
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def _nothing(queue: asyncio.Queue[str | None]) -> bool:
    await asyncio.sleep(_QUIET)

    return queue.empty()


# ....................... #


class TestAnnouncements:
    async def test_a_recorded_run_is_heard_by_its_function_name(
        self, store: PostgresDurableRunStore, heard: asyncio.Queue[str | None]
    ) -> None:
        await store.enqueue("reindex", input_json=None)

        assert await asyncio.wait_for(heard.get(), timeout=5) == "reindex"

    async def test_a_run_recorded_in_a_transaction_is_heard_on_commit_only(
        self,
        pg_client: PostgresClient,
        store: PostgresDurableRunStore,
        heard: asyncio.Queue[str | None],
    ) -> None:
        async with pg_client.transaction():
            await store.enqueue("reindex", input_json=None)
            # A loop woken now would sweep for a run it cannot see yet.
            assert await _nothing(heard)

        assert await asyncio.wait_for(heard.get(), timeout=5) == "reindex"

    async def test_a_rolled_back_run_is_never_heard(
        self,
        pg_client: PostgresClient,
        store: PostgresDurableRunStore,
        heard: asyncio.Queue[str | None],
    ) -> None:
        with pytest.raises(RuntimeError):
            async with pg_client.transaction():
                await store.enqueue("reindex", input_json=None)
                raise RuntimeError("rolled back")

        assert await _nothing(heard)

    async def test_a_joined_run_is_heard_only_when_its_due_time_may_move(
        self, store: PostgresDurableRunStore, heard: asyncio.Queue[str | None]
    ) -> None:
        await store.enqueue(
            "reindex", input_json=None, coalesce_key="c", available_in=timedelta(hours=1)
        )
        assert await asyncio.wait_for(heard.get(), timeout=5) == "reindex"

        await store.enqueue("reindex", input_json=None, coalesce_key="c")
        assert await _nothing(heard)

        await store.enqueue(
            "reindex", input_json=None, coalesce_key="c", coalesce_due=DurableCoalesceDue.SOONER
        )
        assert await asyncio.wait_for(heard.get(), timeout=5) == "reindex"

    async def test_a_joined_run_is_announced_under_its_own_function(
        self, store: PostgresDurableRunStore, heard: asyncio.Queue[str | None]
    ) -> None:
        # Coalesce keys are not per function: another function's submit can join the run.
        await store.enqueue(
            "reindex", input_json=None, coalesce_key="c", available_in=timedelta(hours=1)
        )
        assert await asyncio.wait_for(heard.get(), timeout=5) == "reindex"

        await store.enqueue(
            "report", input_json=None, coalesce_key="c", coalesce_due=DurableCoalesceDue.SOONER
        )

        assert await asyncio.wait_for(heard.get(), timeout=5) == "reindex"

    async def test_a_run_whose_announcement_fails_is_not_recorded(
        self, pg_client: PostgresClient, run_table: str, store: PostgresDurableRunStore
    ) -> None:
        # Postgres refuses a notification payload of 8000 bytes or more.
        with pytest.raises(CoreException):
            await store.enqueue("x" * 9000, input_json=None)

        assert await pg_client.fetch_value(f"SELECT count(*) FROM {run_table}") == 0

    async def test_a_submit_that_claims_its_own_run_announces_nothing(
        self, store: PostgresDurableRunStore, heard: asyncio.Queue[str | None]
    ) -> None:
        await store.enqueue("reindex", input_json=None, wake=False)

        assert await _nothing(heard)

    async def test_a_store_without_a_channel_announces_nothing(
        self, pg_client: PostgresClient, run_table: str, heard: asyncio.Queue[str | None]
    ) -> None:
        quiet = PostgresDurableRunStore(
            client=pg_client, config=PostgresDurableRunConfig(relation=("public", run_table))
        )

        await quiet.enqueue("reindex", input_json=None)

        assert await _nothing(heard)


# ....................... #


class TestRecoveryLoop:
    async def test_a_recorded_run_completes_long_before_the_interval(
        self, pg_client: PostgresClient, postgres_container: Any, run_table: str, channel: str
    ) -> None:
        step_table = f"durable_step_{uuid4().hex[:8]}"
        await create_durable_table(pg_client, "step", "public", step_table)
        done = asyncio.Event()

        async def body(ctx: ExecutionContext, input_json: dict[str, Any] | None) -> None:
            done.set()

        registry = DurableFunctionRegistry()
        registry.register("reindex", body)
        runner = DurableFunctionRunner(registry=registry)
        runtime = ExecutionRuntime(
            deps=DepsRegistry.from_modules(
                PostgresDepsModule(
                    client=pg_client,
                    durable_run=PostgresDurableRunConfig(
                        relation=("public", run_table), wake_channel=channel
                    ),
                    durable_step=PostgresDurableStepConfig(relation=("public", step_table)),
                )
            ).freeze()
        )
        step = durable_recovery_background_lifecycle_step(
            runner=runner,
            interval=timedelta(hours=1),
            wake=PostgresDurableRunWakes(dsn=_dsn(postgres_container), channel=channel),
        )

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)

            try:
                # Past the startup sweep and the listener's own, so only a wake can start it.
                await asyncio.sleep(1.0)
                await runner.enqueue(ctx, "reindex")

                await asyncio.wait_for(done.wait(), timeout=5)

            finally:
                await step.shutdown(ctx)


# ....................... #


class TestRoutedDatabases:
    async def test_each_routed_database_is_heard_while_its_pool_is_open(
        self, pg_client: PostgresClient, postgres_container: Any, channel: str
    ) -> None:
        base = _dsn(postgres_container)
        other_db = f"wake_{uuid4().hex[:8]}"
        await pg_client.execute(f"CREATE DATABASE {other_db}")
        other_dsn = f"{base.rsplit('/', 1)[0]}/{other_db}"
        table = f"durable_run_{uuid4().hex[:8]}"
        other = PostgresClient()
        await other.initialize(dsn=other_dsn, config=PostgresConfig(min_size=1, max_size=2))
        here, there = uuid4(), uuid4()
        tenant, bind = tenant_holder()
        routed = RoutedPostgresClient(
            secrets=MemSecretsTenantByPath(
                resource_suffix="dsn", values_by_tenant={here: base, there: other_dsn}
            ),
            secret_ref_for_tenant=lambda tid: tenant_secret_ref(tid, "dsn"),
            tenant_provider=tenant,
            pool_config=PostgresConfig(min_size=1, max_size=2),
        )
        store = PostgresDurableRunStore(
            client=routed,
            config=PostgresDurableRunConfig(relation=("public", table), wake_channel=channel),
        )
        heard: asyncio.Queue[str | None] = asyncio.Queue()

        await create_durable_table(pg_client, "run", "public", table)
        await create_durable_table(other, "run", "public", table)
        await routed.startup()
        listener = asyncio.create_task(
            RoutedPostgresDurableRunWakes(client=routed, channel=channel).listen(heard.put_nowait)
        )

        async def next_heard() -> str | None:
            return await asyncio.wait_for(heard.get(), timeout=5)

        try:
            assert await next_heard() is None  # listening, with no database open yet

            for tid, name in ((here, "here"), (there, "there")):
                bind(tid)
                # The first routed call opens the tenant's pool, and so its database's
                # listener, which asks for a sweep once it listens.
                await routed.fetch_value("SELECT 1")
                assert await next_heard() is None
                await store.enqueue(name, input_json=None)
                assert await next_heard() == name

            await routed.evict_tenant(there)
            await asyncio.sleep(_QUIET)
            await other.execute(f"SELECT pg_notify('{channel}', 'unheard')")

            # The evicted database is no longer heard; the other one still is.
            assert await _nothing(heard)
            bind(here)
            await store.enqueue("here", input_json=None)
            assert await next_heard() == "here"

        finally:
            listener.cancel()
            await asyncio.gather(listener, return_exceptions=True)
            await routed.close()
            await other.close()
            await pg_client.execute(f"DROP DATABASE {other_db} WITH (FORCE)")
