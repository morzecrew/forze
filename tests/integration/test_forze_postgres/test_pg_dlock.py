"""What the Postgres lock does that the battery cannot ask of every backend.

The battery runs with a long lease and one adapter. These are the properties of a lease row:
it lapses on the database's clock, it is taken outside the caller's transaction, its fencing
counter outlives the process that drew from it, and concurrent takers get one winner.

The lifetime tests run on a database clock the test moves (:mod:`tests.support.pg_clock`),
so a lease lapses when the test says and not when a loaded runner happens to be slow.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from urllib.parse import quote
from uuid import uuid4

import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from forze.application.contracts.dlock import DistributedLockSpec
from forze_postgres.adapters.dlock import PostgresDistributedLockAdapter
from forze_postgres.adapters.store_schema import dlock_shape
from forze_postgres.execution.deps.configs import PostgresDistributedLockConfig
from forze_postgres.kernel.client import PostgresClient, PostgresConfig
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table
from tests.support.pg_clock import PgClock, pg_clock

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

type LockFactory = Callable[..., PostgresDistributedLockAdapter]


@pytest_asyncio.fixture
async def table(pg_client: PostgresClient) -> str:
    name = f"dlock_{uuid4().hex[:8]}"
    shape = dlock_shape(PostgresDistributedLockConfig(relation=UNUSED_RELATION))
    await create_owned_table(pg_client, shape, "public", name)

    return name


@pytest.fixture
def lock_for(pg_client: PostgresClient, table: str) -> LockFactory:
    def _build(
        *,
        client: PostgresClient = pg_client,
        name: str = "jobs",
        ttl: timedelta = timedelta(seconds=60),
    ) -> PostgresDistributedLockAdapter:
        return PostgresDistributedLockAdapter(
            client=client,
            config=PostgresDistributedLockConfig(relation=("public", table)),
            spec=DistributedLockSpec(name=name, ttl=ttl),
        )

    return _build


def _dsn(postgres_container) -> str:
    return postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")


@pytest_asyncio.fixture
async def clock(pg_client: PostgresClient, postgres_container) -> AsyncIterator[PgClock]:
    async with pg_clock(pg_client, _dsn(postgres_container)) as moved:
        yield moved


@pytest_asyncio.fixture
async def other_client(postgres_container) -> AsyncIterator[PostgresClient]:
    """A second process's client: its own pool on the same database."""

    url = _dsn(postgres_container)
    client = PostgresClient()
    await client.initialize(dsn=url, config=PostgresConfig(min_size=1, max_size=2))

    yield client

    await client.close()


# ....................... #


async def test_a_lease_lapses_on_the_database_clock(lock_for: LockFactory, clock: PgClock) -> None:
    lock = lock_for(client=clock.client, ttl=timedelta(seconds=30))
    first = await lock.acquire("k", "alice")
    assert first is not None and first.token == 1

    await clock.advance(timedelta(seconds=29))
    assert await lock.get_ttl("k") == timedelta(seconds=1)

    await clock.advance(timedelta(seconds=1))  # the lifetime's last instant: lapsed

    assert await lock.is_locked("k") is False
    assert await lock.get_owner("k") is None
    assert await lock.get_ttl("k") is None
    # The lapsed holder can neither extend nor release what is no longer theirs.
    assert await lock.reset("k", "alice") is False
    assert await lock.release("k", "alice") is False

    second = await lock.acquire("k", "bob")
    assert second is not None and second.token == 2
    assert await lock.get_owner("k") == "bob"


async def test_reset_gives_a_fresh_lifetime(lock_for: LockFactory, clock: PgClock) -> None:
    lock = lock_for(client=clock.client, ttl=timedelta(seconds=30))
    assert await lock.acquire("k", "alice") is not None

    await clock.advance(timedelta(seconds=20))
    assert await lock.reset("k", "alice") is True
    await clock.advance(timedelta(seconds=20))

    # Past the first lifetime, inside the second.
    assert await lock.get_owner("k") == "alice"
    assert await lock.get_ttl("k") == timedelta(seconds=10)


async def test_a_lease_survives_the_callers_rollback(
    pg_client: PostgresClient, lock_for: LockFactory, other_client: PostgresClient
) -> None:
    lock = lock_for()

    with pytest.raises(RuntimeError):
        async with pg_client.transaction():
            assert await lock.acquire("k", "alice") is not None
            # Already visible to another process, before the caller's transaction ends.
            assert await lock_for(client=other_client).get_owner("k") == "alice"
            raise RuntimeError("roll back")

    assert await lock_for(client=other_client).get_owner("k") == "alice"


async def test_the_fence_outlives_the_process_that_drew_it(
    lock_for: LockFactory, other_client: PostgresClient
) -> None:
    lock = lock_for()

    for expected in (1, 2, 3):
        held = await lock.acquire("k", "alice")
        assert held is not None and held.token == expected
        assert await lock.release("k", "alice") is True

    restarted = lock_for(client=other_client)
    held = await restarted.acquire("k", "bob")

    assert held is not None and held.token == 4


async def test_concurrent_takers_get_one_winner(
    lock_for: LockFactory, other_client: PostgresClient
) -> None:
    locks = [lock_for(), lock_for(client=other_client)] * 4
    results = await asyncio.gather(
        *(lock.acquire("k", f"owner-{i}") for i, lock in enumerate(locks))
    )
    winners = [result for result in results if result is not None]

    assert len(winners) == 1
    assert winners[0].token == 1
    assert await locks[0].get_owner("k") == winners[0].owner


async def test_two_specs_on_one_table_hold_their_own_keys(lock_for: LockFactory) -> None:
    jobs, reports = lock_for(name="jobs"), lock_for(name="reports")

    assert await jobs.acquire("k", "alice") is not None
    held = await reports.acquire("k", "bob")

    assert held is not None and held.token == 1
    assert await jobs.get_owner("k") == "alice"


async def test_the_owner_cannot_take_its_own_live_lease_again(lock_for: LockFactory) -> None:
    lock = lock_for()
    assert await lock.acquire("k", "alice") is not None

    assert await lock.acquire("k", "alice") is None


# ....................... #

_FROZEN_AT = "2027-03-13 12:00:00 America/Denver"
"""A day before Denver moves its clocks forward: one calendar day later is 23 hours later."""


@pytest_asyncio.fixture
async def denver_clock(pg_client: PostgresClient, postgres_container) -> AsyncIterator[PgClock]:
    """The database clock at :data:`_FROZEN_AT`, read by sessions that run in Denver time."""

    async with pg_clock(
        pg_client, _dsn(postgres_container), start=_FROZEN_AT, time_zone="America/Denver"
    ) as frozen:
        yield frozen


async def test_a_lease_lasts_its_ttl_in_elapsed_time_whatever_the_session_time_zone(
    lock_for: LockFactory, denver_clock: PgClock, table: str
) -> None:
    denver_client = denver_clock.client
    lock = lock_for(client=denver_client, ttl=timedelta(hours=24))
    assert await lock.acquire("k", "alice") is not None

    elapsed = await denver_client.fetch_value(
        f"SELECT expires_at - '{_FROZEN_AT}'::timestamptz FROM public.{table}",  # type: ignore[arg-type]
    )
    assert elapsed == timedelta(hours=24)

    assert await lock.reset("k", "alice") is True
    assert await denver_client.fetch_value(
        f"SELECT expires_at - '{_FROZEN_AT}'::timestamptz FROM public.{table}",  # type: ignore[arg-type]
    ) == timedelta(hours=24)


@pytest_asyncio.fixture
async def stepping_client(
    pg_client: PostgresClient, postgres_container
) -> AsyncIterator[PostgresClient]:
    """A client whose ``clock_timestamp()`` moves an hour forward on every call."""

    schema = f"stepping_{uuid4().hex[:8]}"
    await pg_client.execute(f"CREATE SCHEMA {schema}")  # type: ignore[arg-type]
    await pg_client.execute(f"CREATE SEQUENCE {schema}.ticks")  # type: ignore[arg-type]
    await pg_client.execute(
        f"CREATE FUNCTION {schema}.clock_timestamp() RETURNS timestamptz "  # type: ignore[arg-type]
        f"LANGUAGE sql AS $$ SELECT '2027-01-01 00:00:00+00'::timestamptz "
        f"+ nextval('{schema}.ticks') * interval '1 hour' $$"
    )
    url = _dsn(postgres_container)
    options = f"-c search_path={schema},public,pg_catalog"
    client = PostgresClient()
    await client.initialize(
        dsn=f"{url}?options={quote(options)}", config=PostgresConfig(min_size=1, max_size=2)
    )

    yield client

    await client.close()


async def test_the_remaining_ttl_reads_the_clock_once(
    lock_for: LockFactory, stepping_client: PostgresClient, table: str
) -> None:
    # Lapses at 01:30, between the first reading (01:00) and a second one (02:00).
    await stepping_client.execute(
        f"INSERT INTO public.{table} VALUES "  # type: ignore[arg-type]
        "('jobs', '', 'k', 'alice', '2027-01-01 01:30:00+00', 1)"
    )

    assert await lock_for(client=stepping_client).get_ttl("k") == timedelta(minutes=30)
