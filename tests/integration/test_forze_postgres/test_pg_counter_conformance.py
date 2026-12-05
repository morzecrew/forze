"""Postgres counter against a live server — the shared conformance battery.

# covers: CounterPort.incr
# covers: CounterPort.incr_batch
# covers: CounterPort.decr
# covers: CounterPort.reset

The adapters read a database clock the leg moves (:mod:`tests.support.pg_clock`), so the
lifetime checks wait by advancing it, as the mock leg advances its frozen clock: a lifetime
ends when the check says, not when a loaded runner happens to be slow.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from forze.application.contracts.tenancy import TenantIdentity
from forze_postgres.adapters.counter import PostgresCounterAdapter, PostgresCounterAdminAdapter
from forze_postgres.adapters.store_schema import counter_shape
from forze_postgres.execution.deps.configs import PostgresCounterConfig
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from tests.support.counter_conformance import COUNTER_BATTERY, Check, CounterHarness
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table
from tests.support.pg_clock import pg_clock

# ----------------------- #


@pytest_asyncio.fixture
async def harness(pg_client, postgres_container) -> AsyncIterator[CounterHarness]:
    table = f"counter_conf_{uuid4().hex[:8]}"
    shape = counter_shape(PostgresCounterConfig(relation=UNUSED_RELATION))
    await create_owned_table(pg_client, shape, "public", table)
    dsn = postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")

    async with pg_clock(pg_client, dsn) as clock:
        yield _harness(table, clock.client, clock.advance, pg_client)


def _harness(table: str, client, wait, pg_client) -> CounterHarness:
    """The adapters on *client*, whose sessions read the clock *wait* moves."""

    run = uuid4().hex[:8]
    config = PostgresCounterConfig(relation=("public", table))
    # Wired like the factory does it: the introspector is how the adapter finds the
    # ``expires_at`` column, without which a ttl is refused.
    introspector = PostgresIntrospector(client=client)

    def _for_tenant(tenant: UUID) -> PostgresCounterAdapter:
        # One relation, two tenants — the shared-store shape the mock cannot represent.
        return PostgresCounterAdapter(
            client=client,
            config=config,
            route="conformance",
            introspector=introspector,
            tenant_aware=True,
            tenant_provider=lambda: TenantIdentity(tenant_id=tenant),
        )

    async def _legacy(suffix: str, value: int) -> None:
        # The pre-route key: no route tag, ``s:`` + the suffix, no tenant.
        await pg_client.execute(
            f"INSERT INTO {table} (tenant_id, suffix, value) VALUES ('', %s, %s)",
            [f"s:{suffix}", value],
        )

    return CounterHarness(
        counter=PostgresCounterAdapter(
            client=client,
            config=config,
            route="conformance",
            introspector=introspector,
        ),
        suffix=lambda name: f"{name}-{run}",
        admin=PostgresCounterAdminAdapter(
            client=client,
            config=config,
            route="conformance",
            introspector=introspector,
        ),
        legacy=_legacy,
        wait=wait,
        for_tenant=_for_tenant,
        # The store, not the adapter, refuses a step out of range, with a kind of its own.
        checks_steps=False,
    )


@pytest.mark.conformance(plane="counter", engine="postgres")
@pytest.mark.parametrize("check", COUNTER_BATTERY, ids=lambda check: check.__name__)
async def test_counter_battery(check: Check, harness: CounterHarness) -> None:
    await check(harness)
