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
from forze.base.exceptions import CoreException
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
from forze_postgres.execution.lifecycle import delivery_retention
from forze_postgres.execution.lifecycle.delivery_retention import (
    DEFAULT_ROWS_COUNTED,
    PARTITION_MARK,
    _lock_key,
    partition_name,
)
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
    admin: psycopg.AsyncConnection,
    log: PostgresQualifiedName,
    name: str,
    start: datetime,
    *,
    mark: bool = False,
) -> None:
    """Attach a day partition by hand; *mark* labels it as the rotation labels its own."""

    partition = sql.Identifier(log.schema, name)
    await admin.execute(sql.SQL("CREATE TABLE {} (LIKE {})").format(partition, log.ident()))
    await admin.execute(
        sql.SQL("ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}) TO ({})").format(
            log.ident(), partition, sql.Literal(start), sql.Literal(start + timedelta(days=1))
        )
    )

    if mark:
        await admin.execute(
            sql.SQL("COMMENT ON TABLE {} IS {}").format(partition, sql.Literal(PARTITION_MARK))
        )


async def _insert(
    connection: psycopg.AsyncConnection, log: PostgresQualifiedName, published_at: str
) -> None:
    await connection.execute(
        sql.SQL(
            "INSERT INTO {} (id, outbox_route, event_id, published_at) "
            "VALUES (gen_random_uuid(), 'r', gen_random_uuid(), {})"
        ).format(log.ident(), sql.SQL(published_at))  # type: ignore[arg-type]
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
    await _attach(admin, log, *old, today - timedelta(days=10), mark=True)
    await _attach(admin, log, *recent, today - timedelta(days=2), mark=True)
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


async def test_a_partition_the_application_made_under_the_name_is_never_dropped(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)
    (theirs,) = _days(today, -10)
    await _attach(admin, log, theirs, today - timedelta(days=10))

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert rotation.dropped == ()
    assert theirs in await _partitions(admin, log)


async def test_a_default_partition_in_another_schema_is_counted_where_it_is(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    elsewhere = f"{log.schema}_x"
    await admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(elsewhere)))
    await admin.execute(
        sql.SQL("DROP TABLE {}").format(sql.Identifier(log.schema, f"{_LOG}_default"))
    )
    await admin.execute(
        sql.SQL("CREATE TABLE {} PARTITION OF {} DEFAULT").format(
            sql.Identifier(elsewhere, f"{_LOG}_default"), log.ident()
        )
    )
    await _insert(admin, log, "now() + interval '30 days'")

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert rotation.default_rows == 1
    assert len(rotation.created) == 3


async def test_the_default_partition_is_counted_up_to_a_bound(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    await admin.execute(
        sql.SQL(
            "INSERT INTO {} (id, outbox_route, event_id, published_at) "
            "SELECT gen_random_uuid(), 'r', gen_random_uuid(), now() + interval '30 days' "
            "FROM generate_series(1, %s)"
        ).format(log.ident()),
        (DEFAULT_ROWS_COUNTED + 5,),
    )

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert rotation.default_rows == DEFAULT_ROWS_COUNTED


async def test_a_backlog_of_drops_never_holds_the_log_for_their_sum(
    dsn: str, admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    # Five expired partitions, four of them held by a reader, so each of their detaches
    # waits out the lock timeout. A pass's insert must wait out one such wait at most.
    today = await _today(admin)
    expired = [partition_name(_LOG, today - timedelta(days=10 + k), "day") for k in range(5)]

    for k, name in enumerate(expired):
        await _attach(admin, log, name, today - timedelta(days=10 + k), mark=True)

    await rotate_delivery_log(client, log, **{**_KEEP, "retention": timedelta(days=30)})
    reader = await psycopg.AsyncConnection.connect(dsn)
    inserter = await psycopg.AsyncConnection.connect(dsn, autocommit=True)

    try:
        await reader.execute(
            sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(
                sql.SQL(", ").join(sql.Identifier(log.schema, name) for name in expired[1:])
            )
        )
        await inserter.execute("SET statement_timeout = '700ms'")
        rotation = asyncio.create_task(
            rotate_delivery_log(
                client, log, **{**_KEEP, "lock_timeout": timedelta(milliseconds=300)}
            )
        )
        await asyncio.sleep(0.1)
        await _insert(inserter, log, "now()")
        result = await rotation

    finally:
        await reader.rollback()
        await reader.close()
        await inserter.close()

    assert result.dropped == (expired[0],)
    assert len(result.held) == 4
    # Lock and statement bounds are equal, so either may end a wait first.
    assert all(
        reason.endswith(
            (
                "its lock was not granted within the lock timeout",
                "it did not finish within the lock timeout",
            )
        )
        for reason in result.held
    )


async def test_a_log_that_is_not_partitioned_is_refused(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    plain = PostgresQualifiedName(log.schema, "plain_log")
    await admin.execute(sql.SQL("CREATE TABLE {} (id uuid)").format(plain.ident()))

    with pytest.raises(CoreException) as error:
        await rotate_delivery_log(client, plain, **_KEEP)

    assert error.value.code == "delivery_log_not_partitioned"


async def test_a_day_a_partition_of_yours_covers_is_left_unmade(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)
    week = sql.Identifier(log.schema, f"{_LOG}_week")
    await admin.execute(sql.SQL("CREATE TABLE {} (LIKE {})").format(week, log.ident()))
    await admin.execute(
        sql.SQL("ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}) TO ({})").format(
            log.ident(),
            week,
            sql.Literal(today + timedelta(days=1)),
            sql.Literal(today + timedelta(days=8)),
        )
    )

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert set(rotation.created) == _days(today, 0)
    assert len(rotation.held) == 2
    assert all("another partition covers" in reason for reason in rotation.held)


async def test_drops_stop_when_another_worker_takes_the_log_between_them(
    admin: psycopg.AsyncConnection,
    client: PostgresClient,
    log: PostgresQualifiedName,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    today = await _today(admin)
    expired = [partition_name(_LOG, today - timedelta(days=10 + k), "day") for k in range(2)]

    for k, name in enumerate(expired):
        await _attach(admin, log, name, today - timedelta(days=10 + k), mark=True)

    # The days ahead exist already, so the rotation below takes the lock to read, then to drop.
    await rotate_delivery_log(client, log, **{**_KEEP, "retention": timedelta(days=30)})
    hold = delivery_retention._hold
    calls: list[int] = []

    async def first_only(*args: Any) -> bool:
        calls.append(1)
        return await hold(*args) if len(calls) == 1 else False

    monkeypatch.setattr(delivery_retention, "_hold", first_only)

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert rotation.dropped == ()
    assert rotation.held == (f"{expired[0]}: another worker is rotating the log",)
    assert set(expired) <= await _partitions(admin, log)


async def test_a_partition_another_worker_dropped_meanwhile_is_passed_over(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)
    (expired,) = _days(today, -10)
    await _attach(admin, log, expired, today - timedelta(days=10), mark=True)
    gone = delivery_retention._Partition(
        schema=log.schema,
        name=expired,
        catch_all=False,
        made=True,
        lower=today - timedelta(days=10),
        upper=today - timedelta(days=9),
    )
    await admin.execute(
        sql.SQL("ALTER TABLE {} DETACH PARTITION {}").format(
            log.ident(), sql.Identifier(log.schema, expired)
        )
    )

    outcome = await delivery_retention._drop(
        client, log, gone, retention=timedelta(days=3), lock_timeout=timedelta(milliseconds=200)
    )

    assert outcome == delivery_retention._GONE


async def test_a_rotation_inside_a_callers_transaction_is_refused(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    # Its transactions would be savepoints, and each drop's lock would last until the
    # caller's commit.
    with pytest.raises(CoreException) as error:
        async with client.transaction():
            await rotate_delivery_log(client, log, **_KEEP)

    assert error.value.code == "delivery_log_rotation_in_transaction"
    assert await _partitions(admin, log) == {f"{_LOG}_default"}


async def test_each_attached_day_lets_go_of_the_default_partition_before_the_next(
    dsn: str, client: PostgresClient, log: PostgresQualifiedName, monkeypatch: pytest.MonkeyPatch
) -> None:
    # An attach locks DEFAULT while it checks it. Before the next day is named, another
    # session must be able to lock DEFAULT at once.
    held_between: list[bool] = []
    name = delivery_retention.partition_name
    default = sql.Identifier(log.schema, f"{_LOG}_default")

    def probing(table: str, start: datetime, period: Any) -> str:
        with psycopg.connect(dsn) as probe:
            try:
                probe.execute(
                    sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE NOWAIT").format(default)
                )
                held_between.append(False)

            except psycopg.errors.LockNotAvailable:
                held_between.append(True)

        return name(table, start, period)

    monkeypatch.setattr(delivery_retention, "partition_name", probing)

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert len(rotation.created) == 3
    assert held_between == [False, False, False]


async def test_a_mark_cleared_while_the_drop_waits_keeps_the_partition(
    dsn: str, admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)
    (expired,) = _days(today, -10)
    await _attach(admin, log, expired, today - timedelta(days=10), mark=True)
    partition = sql.Identifier(log.schema, expired)
    clearing = await psycopg.AsyncConnection.connect(dsn)

    try:
        # The application takes its mark back; COMMENT holds the partition until it commits.
        await clearing.execute(sql.SQL("COMMENT ON TABLE {} IS NULL").format(partition))
        rotation = asyncio.create_task(
            rotate_delivery_log(client, log, **{**_KEEP, "lock_timeout": timedelta(seconds=3)})
        )
        await asyncio.sleep(0.5)
        await clearing.commit()
        result = await rotation

    finally:
        await clearing.close()

    assert result.dropped == ()
    assert expired in await _partitions(admin, log)


async def test_a_log_without_a_default_partition_still_gets_its_days(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    await admin.execute(
        sql.SQL("DROP TABLE {}").format(sql.Identifier(log.schema, f"{_LOG}_default"))
    )

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert set(rotation.created) == _days(await _today(admin), 0, 1, 2)
    assert rotation.default_rows == 0


async def test_attaches_stop_when_another_worker_takes_the_log_between_them(
    admin: psycopg.AsyncConnection,
    client: PostgresClient,
    log: PostgresQualifiedName,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hold = delivery_retention._hold
    calls: list[int] = []

    async def first_only(*args: Any) -> bool:
        calls.append(1)
        return await hold(*args) if len(calls) == 1 else False

    monkeypatch.setattr(delivery_retention, "_hold", first_only)

    rotation = await rotate_delivery_log(client, log, **_KEEP)
    (today,) = _days(await _today(admin), 0)

    assert rotation.created == ()
    assert rotation.held == (f"{today}: another worker is rotating the log",)


async def test_a_day_another_worker_made_meanwhile_is_passed_over(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    today = await _today(admin)
    (name,) = _days(today, 0)
    await _attach(admin, log, name, today, mark=True)

    outcome = await delivery_retention._attach(
        client, log, name, today, today + timedelta(days=1), lock_timeout=timedelta(seconds=1)
    )

    assert outcome == delivery_retention._GONE


async def test_a_session_zone_with_a_clock_change_drops_on_elapsed_time(
    dsn: str, admin: psycopg.AsyncConnection, log: PostgresQualifiedName
) -> None:
    # 30 days back from late November crosses New York's 1 November clock change, so 30
    # local days are 721 hours. The partition ends 720.5 hours ago: past the retention.
    cursor = await admin.execute("SELECT now() - interval '720 hours' - interval '30 minutes'")
    row = await cursor.fetchone()
    assert row is not None
    upper: datetime = row[0]
    name = f"{_LOG}_backlog"
    await _attach(admin, log, name, upper - timedelta(days=1), mark=True)
    zoned = PostgresClient()
    await zoned.initialize(
        f"{dsn}?options=-c%20TimeZone%3DAmerica%2FNew_York",
        config=PostgresConfig(min_size=0, max_size=2),
    )

    try:
        rotation = await rotate_delivery_log(
            zoned, log, **{**_KEEP, "retention": timedelta(days=30)}
        )

    finally:
        await zoned.close()

    assert rotation.dropped == (name,)


async def test_a_default_partition_that_cannot_be_counted_leaves_the_count_unknown(
    dsn: str, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    holder = await psycopg.AsyncConnection.connect(dsn)

    try:
        await holder.execute(
            sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(
                sql.Identifier(log.schema, f"{_LOG}_default")
            )
        )
        rotation = await rotate_delivery_log(client, log, **_KEEP)

    finally:
        await holder.rollback()
        await holder.close()

    assert rotation.default_rows is None


async def test_a_table_holding_a_days_name_outside_the_log_is_reported(
    admin: psycopg.AsyncConnection, client: PostgresClient, log: PostgresQualifiedName
) -> None:
    (today,) = _days(await _today(admin), 0)
    await admin.execute(
        sql.SQL("CREATE TABLE {} (id uuid)").format(sql.Identifier(log.schema, today))
    )

    rotation = await rotate_delivery_log(client, log, **_KEEP)

    assert today not in rotation.created
    assert f"{today}: a table of that name exists outside the log" in rotation.held
