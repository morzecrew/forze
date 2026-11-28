"""Partitions of a delivery log kept on a real server: made ahead, dropped past retention.

# covers: rotate_delivery_log, postgres_delivery_log_retention_lifecycle_step
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

import psycopg
import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from psycopg import sql
from pydantic import BaseModel

from forze.application.contracts.outbox import OutboxSpec
from forze.base.serialization import PydanticModelCodec
from forze.testing import context_from_deps
from forze_postgres import (
    PostgresClient,
    PostgresConfig,
    owned_relations,
    postgres_delivery_log_retention_lifecycle_step,
    rotate_delivery_log,
)
from forze_postgres.execution.deps import PostgresDepsModule
from forze_postgres.execution.deps.configs import PostgresOutboxConfig
from forze_postgres.execution.lifecycle.delivery_retention import _lock_key, partition_name
from forze_postgres.kernel.catalog import PostgresIntrospector
from forze_postgres.kernel.catalog.owned import diff_relation, read_catalog, render_diff, render_sql
from forze_postgres.kernel.client.value_objects import PostgresTransactionOptions
from forze_postgres.kernel.gateways.base import PostgresQualifiedName
from tests.support.schema_snapshots import deps_for
from tests.support.sql_statements import split_sql

pytestmark = pytest.mark.integration

_LOG = "outbox_delivered"
_KEEP: dict[str, Any] = {
    "period": "day",
    "ahead": 2,
    "retention": timedelta(days=3),
    "lock_timeout": timedelta(milliseconds=200),
}

# ----------------------- #


class _Payload(BaseModel):
    label: str


@pytest.fixture
def dsn(postgres_container) -> str:
    return postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")


@pytest_asyncio.fixture
async def admin(dsn: str) -> AsyncIterator[psycopg.AsyncConnection]:
    connection = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    yield connection
    await connection.close()


async def _client(dsn: str) -> PostgresClient:
    client = PostgresClient()
    await client.initialize(dsn, config=PostgresConfig(min_size=0, max_size=2))
    return client


@pytest_asyncio.fixture
async def client(dsn: str) -> AsyncIterator[PostgresClient]:
    pg = await _client(dsn)
    yield pg
    await pg.close()


@pytest_asyncio.fixture
async def log(admin: psycopg.AsyncConnection) -> PostgresQualifiedName:
    """A fresh schema holding the delivery log as ``forze schema sql`` prints it."""

    schema = f"dlog_{uuid4().hex[:8]}"
    await admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    relation = next(r for r in owned_relations(deps_for(schema)).bound if r.name == _LOG)

    for statement in split_sql(render_sql([relation], version="9.9.9")):
        await admin.execute(sql.SQL(statement))  # type: ignore[arg-type]

    return PostgresQualifiedName(schema, _LOG)


async def _partitions(admin: psycopg.AsyncConnection, log: PostgresQualifiedName) -> set[str]:
    cursor = await admin.execute(
        "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
        "WHERE i.inhparent = %s::regclass",
        (f'"{log.schema}"."{log.name}"',),
    )
    return {row[0] for row in await cursor.fetchall()}


async def _today(admin: psycopg.AsyncConnection) -> datetime:
    cursor = await admin.execute("SELECT date_trunc('day', now(), 'UTC')")
    row = await cursor.fetchone()
    assert row is not None
    return row[0]


def _days(today: datetime, *offsets: int) -> set[str]:
    return {partition_name(_LOG, today + timedelta(days=k), "day") for k in offsets}


async def _attach(
    admin: psycopg.AsyncConnection, log: PostgresQualifiedName, name: str, start: datetime
) -> None:
    await admin.execute(
        sql.SQL("CREATE TABLE {} (LIKE {})").format(sql.Identifier(log.schema, name), log.ident())
    )
    await admin.execute(
        sql.SQL("ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}) TO ({})").format(
            log.ident(),
            sql.Identifier(log.schema, name),
            sql.Literal(start),
            sql.Literal(start + timedelta(days=1)),
        )
    )


# ....................... #


async def test_a_rotation_makes_the_days_ahead_once_and_the_diff_stays_clean(
    dsn: str, admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)

    first = await rotate_delivery_log(client, log, **_KEEP)
    second = await rotate_delivery_log(client, log, **_KEEP)

    assert set(first.created) == _days(today, 0, 1, 2)
    assert second.created == ()
    assert first.default_rows == 0
    assert await _partitions(admin, log) == {f"{_LOG}_default", *_days(today, 0, 1, 2)}

    # The partitions are attached copies of the log, so the startup check reads it as forze
    # declared it.
    relation = next(r for r in owned_relations(deps_for(log.schema)).bound if r.name == _LOG)
    introspector = PostgresIntrospector(client=client)

    async with client.transaction(options=PostgresTransactionOptions(read_only=True)):
        delta = diff_relation(relation, await read_catalog(introspector, relation))

    assert render_diff([delta], version="9.9.9") == ""


async def test_only_its_own_partitions_wholly_past_the_retention_are_dropped(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)
    old, recent = _days(today, -10), _days(today, -2)
    await _attach(admin, log, *old, today - timedelta(days=10))
    await _attach(admin, log, *recent, today - timedelta(days=2))
    await _attach(admin, log, f"{_LOG}_archive", today - timedelta(days=20))

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert set(rotation.dropped) == old
    remaining = await _partitions(admin, log)
    assert recent <= remaining
    assert f"{_LOG}_archive" in remaining
    assert f"{_LOG}_default" in remaining
    assert not old & remaining


async def test_a_second_worker_does_nothing_while_the_first_holds_the_log(
    dsn: str, admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    holder = await psycopg.AsyncConnection.connect(dsn)

    try:
        await holder.execute("SELECT pg_advisory_xact_lock(%s)", (_lock_key(log),))
        blocked = await rotate_delivery_log(client, log, **_KEEP)

    finally:
        await holder.rollback()
        await holder.close()

    assert blocked.skipped
    assert await _partitions(admin, log) == {f"{_LOG}_default"}

    # Two workers at once: each partition is made once, and neither fails.
    other = await _client(dsn)

    try:
        both = await asyncio.gather(
            rotate_delivery_log(client, log, **_KEEP), rotate_delivery_log(other, log, **_KEEP)
        )

    finally:
        await other.close()

    made = [name for rotation in both for name in rotation.created]
    assert sorted(made) == sorted(_days(await _today(admin), 0, 1, 2))


async def test_a_day_the_default_partition_holds_rows_in_is_left_and_reported(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)
    await admin.execute(
        sql.SQL(
            "INSERT INTO {} (id, outbox_route, event_id, published_at) "
            "VALUES (gen_random_uuid(), 'r', gen_random_uuid(), now() + interval '1 day')"
        ).format(log.ident())
    )

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    (tomorrow,) = _days(today, 1)
    assert set(rotation.created) == _days(today, 0, 2)
    assert rotation.held == (f"{tomorrow}: the DEFAULT partition holds rows in its range",)
    assert rotation.default_rows == 1


async def test_the_step_keeps_an_outbox_routes_log_from_startup(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    spec = OutboxSpec(name="consume", codec=PydanticModelCodec(_Payload))
    ctx = context_from_deps(
        PostgresDepsModule(
            client=client,
            outboxes={
                "consume": PostgresOutboxConfig(
                    relation=(log.schema, "outbox"),
                    storage="consume",
                    delivery_log=(log.schema, log.name),
                )
            },
        )()
    )
    step = postgres_delivery_log_retention_lifecycle_step(
        specs=[spec], retention=timedelta(days=3), interval=timedelta(hours=1)
    )
    expected = {f"{_LOG}_default", *_days(await _today(admin), 0, 1, 2)}

    await step.startup(ctx)

    try:
        async with asyncio.timeout(10):
            while await _partitions(admin, log) != expected:  # noqa: ASYNC110 - polls the server
                await asyncio.sleep(0.05)

    finally:
        await step.shutdown(ctx)
