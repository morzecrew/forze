"""``forze_load`` reading a real Postgres: ``pg_stat_statements``, WAL and the outbox.

The app is a handler on an ``httpx`` transport that runs a fixed number of statements per
call on its own connection, so the run's statements per call is known in advance.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator

import httpx
import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

import psycopg
from psycopg.conninfo import make_conninfo
from testcontainers.postgres import PostgresContainer

from forze_load import Call, ClosedRamp, LoadPlan, PostgresStore, Principal, Scenario, run
from forze_load.store import StoreSampler
from tests.support.docker import ensure_docker_available

pytestmark = pytest.mark.integration

_DSN_ENV = "FORZE_LOAD_TEST_STORE_DSN"
_STATEMENTS_PER_CALL = 3

# ----------------------- #


@pytest.fixture(scope="module")
def postgres() -> Iterator[str]:
    ensure_docker_available()

    with PostgresContainer(image="postgres:18", driver=None).with_command(
        "postgres -c shared_preload_libraries=pg_stat_statements"
    ) as container:
        dsn = container.get_connection_url()

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION pg_stat_statements")
            conn.execute("CREATE DATABASE bare")
            conn.execute("CREATE ROLE monitor LOGIN PASSWORD 'monitor' IN ROLE pg_read_all_stats")
            conn.execute(
                "CREATE TABLE outbox (id serial PRIMARY KEY, status text NOT NULL, "
                "created_at timestamptz NOT NULL)"
            )
            conn.execute("CREATE TABLE writes (id serial PRIMARY KEY, at timestamptz)")
            conn.execute(
                "INSERT INTO outbox (status, created_at) VALUES "
                "('pending', now() - interval '5 seconds'), ('processing', now()), "
                "('published', now() - interval '1 hour')"
            )

        yield dsn


@pytest_asyncio.fixture
async def app(postgres: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[httpx.MockTransport]:
    """An app whose every call runs two reads and a write."""

    monkeypatch.setenv(_DSN_ENV, postgres)
    conn = await psycopg.AsyncConnection.connect(postgres, autocommit=True)

    async def handler(_request: httpx.Request) -> httpx.Response:
        await conn.execute("SELECT 1")
        await conn.execute("SELECT count(*) FROM writes")
        await conn.execute("INSERT INTO writes (at) VALUES (now())")

        return httpx.Response(200)

    yield httpx.MockTransport(handler)

    await conn.close()


async def _get(call: Call) -> httpx.Response:
    return await call.request("GET", "/items")


def _plan(store: PostgresStore) -> LoadPlan:
    return LoadPlan(
        base_url="http://127.0.0.1:9",
        principals=[Principal(name="viewer", mix={"get": 1})],
        scenarios=[Scenario("get", _get, writes=False)],
        store=store,
    )


# ....................... #


async def test_a_ramp_reports_the_statements_each_call_runs(app: httpx.MockTransport) -> None:
    result = await run(
        _plan(PostgresStore(dsn_env=_DSN_ENV)),
        ClosedRamp(steps=[1, 2], step_s=1.0, warm_s=0.2),
        transport=app,
    )

    assert result.meta["store"] == {
        "statements": True,
        "wal": True,
        "outbox": ["outbox"],
        "notes": [],
    }

    for row in result.rows:
        store = row["store"]
        # The window's edges cut at most a call in flight per worker on either side.
        assert store["statements_per_call"] == pytest.approx(_STATEMENTS_PER_CALL, abs=0.2)
        assert store["db_ms_per_call"] > 0
        assert store["wal_kb_per_1k_calls"] > 0
        assert store["outbox"]["outbox"]["backlog"] == 2
        assert store["outbox"]["outbox"]["oldest_s"] >= 5


async def test_the_sampler_leaves_its_own_statements_out(postgres: str) -> None:
    async with StoreSampler(PostgresStore(dsn_env=_DSN_ENV)) as sampler:
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv(_DSN_ENV, postgres)
            await sampler.open()

        first = await sampler.snapshot()
        second = await sampler.snapshot()

    assert first.statements is not None
    assert second.statements == first.statements


async def test_a_database_without_the_extension_still_reports_wal(postgres: str) -> None:
    bare = postgres.rsplit("/", 1)[0] + "/bare"

    async with StoreSampler(PostgresStore(dsn_env=_DSN_ENV)) as sampler:
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv(_DSN_ENV, bare)
            meta = await sampler.open()

        snapshot = await sampler.snapshot()

    assert meta["statements"] is False
    assert meta["wal"] is True
    assert meta["outbox"] == []
    assert any(note.startswith("pg_stat_statements not read") for note in meta["notes"])
    assert "outbox table 'outbox' not found" in meta["notes"]
    assert snapshot.statements is None
    assert snapshot.wal_bytes is not None


async def test_an_outbox_the_role_cannot_read_is_skipped_with_a_note(postgres: str) -> None:
    monitor = make_conninfo(postgres, user="monitor", password="monitor")

    async with StoreSampler(PostgresStore(dsn_env=_DSN_ENV)) as sampler:
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv(_DSN_ENV, monitor)
            meta = await sampler.open()

        snapshot = await sampler.snapshot()

    assert meta["statements"] is True
    assert meta["outbox"] == []
    assert any(note.startswith("outbox table 'outbox' not read") for note in meta["notes"])
    assert snapshot.error is None
    assert snapshot.statements is not None


async def test_a_blocked_read_is_recorded_rather_than_waited_on(postgres: str) -> None:
    async with StoreSampler(PostgresStore(dsn_env=_DSN_ENV), timeout_s=0.5) as sampler:
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv(_DSN_ENV, postgres)
            await sampler.open()

        async with await psycopg.AsyncConnection.connect(postgres) as locker:
            await locker.execute("LOCK TABLE outbox IN ACCESS EXCLUSIVE MODE")
            blocked = await asyncio.wait_for(sampler.snapshot(), timeout=3)
            await locker.rollback()

        after = await sampler.snapshot()

    assert blocked.error is not None
    assert after.error is None
    assert after.outbox["outbox"]["backlog"] == 2
