"""A day-long duration is 24 hours on the database clock, across a DST change too.

Postgres adds a day-based interval in the session's time zone, where the day clocks move
forward is 23 hours long. Each adapter here adds a caller's duration to the database clock, so
each must add it as elapsed seconds. The sessions read a clock the test sets, in Berlin, from
noon UTC the day before the change.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from psycopg import sql

from forze.application.contracts.idempotency import IdempotencyRecord, IdempotencySpec
from forze_postgres.adapters.counter import PostgresCounterAdapter
from forze_postgres.adapters.durable import PostgresDurableRunStore
from forze_postgres.adapters.idempotency import PostgresIdempotencyStore
from forze_postgres.adapters.store_schema import counter_shape, idempotency_shape
from forze_postgres.execution.deps.configs import (
    PostgresCounterConfig,
    PostgresDurableRunConfig,
    PostgresIdempotencyConfig,
)
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.client import PostgresClient
from tests.support.durable_schema import create_durable_table
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table
from tests.support.pg_clock import PgClock, pg_clock

# ----------------------- #

_BEFORE_DST = datetime(2027, 3, 27, 12, 0, tzinfo=UTC)
"""Noon UTC the day before Berlin moves its clocks forward an hour."""

_DAY = timedelta(days=1)


@pytest_asyncio.fixture
async def berlin(pg_client: PostgresClient, postgres_container) -> AsyncIterator[PgClock]:
    dsn = postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")

    async with pg_clock(
        pg_client, dsn, start=_BEFORE_DST.isoformat(), time_zone="Europe/Berlin"
    ) as clock:
        yield clock


async def _value(client: PostgresClient, column: str, table: str) -> datetime:
    return await client.fetch_value(
        sql.SQL("SELECT {c} FROM {t}").format(
            c=sql.Identifier(column), t=sql.Identifier("public", table)
        )
    )


# ....................... #


@pytest.mark.parametrize("operation", ["incr", "reset"])
async def test_a_counter_lifetime(
    pg_client: PostgresClient, berlin: PgClock, operation: str
) -> None:
    table = f"counter_dst_{uuid4().hex[:8]}"
    shape = counter_shape(PostgresCounterConfig(relation=UNUSED_RELATION))
    await create_owned_table(pg_client, shape, "public", table)
    counter = PostgresCounterAdapter(
        client=berlin.client,
        config=PostgresCounterConfig(relation=("public", table)),
        route="dst",
        introspector=PostgresIntrospector(client=berlin.client),
    )

    if operation == "incr":
        await counter.incr(ttl=_DAY)
    else:
        await counter.reset(5, ttl=_DAY)

    assert await _value(pg_client, "expires_at", table) == _BEFORE_DST + timedelta(hours=24)


@pytest.mark.parametrize("operation", ["begin", "commit"])
async def test_an_idempotency_record_lifetime(
    pg_client: PostgresClient, berlin: PgClock, operation: str
) -> None:
    table = f"idem_dst_{uuid4().hex[:8]}"
    shape = idempotency_shape(PostgresIdempotencyConfig(relation=UNUSED_RELATION))
    await create_owned_table(pg_client, shape, "public", table, omit=frozenset({"owner"}))
    store = PostgresIdempotencyStore(
        client=berlin.client,
        spec=IdempotencySpec(name="idem", ttl=_DAY),
        config=PostgresIdempotencyConfig(relation=("public", table)),
    )

    assert await store.begin("op", "k", "h") is None

    if operation == "commit":
        await berlin.advance(timedelta(hours=1))
        await store.commit("op", "k", "h", IdempotencyRecord(result=b"done"))
        expected = _BEFORE_DST + timedelta(hours=25)
    else:
        expected = _BEFORE_DST + timedelta(hours=24)

    assert await _value(pg_client, "expires_at", table) == expected


class TestADurableRun:
    @pytest_asyncio.fixture
    async def table(self, pg_client: PostgresClient) -> str:
        table = f"durable_run_dst_{uuid4().hex[:8]}"
        await create_durable_table(pg_client, "run", "public", table)
        return table

    def _store(self, berlin: PgClock, table: str) -> PostgresDurableRunStore:
        return PostgresDurableRunStore(
            client=berlin.client,
            config=PostgresDurableRunConfig(relation=("public", table)),
            journal=False,
        )

    async def test_delay(self, pg_client: PostgresClient, berlin: PgClock, table: str) -> None:
        await self._store(berlin, table).enqueue("fn", input_json=None, available_in=_DAY)

        assert await _value(pg_client, "available_at", table) == _BEFORE_DST + timedelta(hours=24)

    async def test_lease(self, pg_client: PostgresClient, berlin: PgClock, table: str) -> None:
        store = self._store(berlin, table)
        run = await store.enqueue("fn", input_json=None)
        await store.begin(run.run_id, lease_for=_DAY)

        assert await _value(pg_client, "leased_until", table) == _BEFORE_DST + timedelta(hours=24)

    async def test_purge_window(self, berlin: PgClock, table: str) -> None:
        store = self._store(berlin, table)
        run = await store.enqueue("fn", input_json=None)
        await store.begin(run.run_id, lease_for=timedelta(minutes=5))
        await store.complete(run.run_id, output_json=None)

        await berlin.advance(timedelta(hours=23, minutes=30))
        assert await store.purge_finished(_DAY) == 0

        await berlin.advance(timedelta(hours=1))
        assert await store.purge_finished(_DAY) == 1
