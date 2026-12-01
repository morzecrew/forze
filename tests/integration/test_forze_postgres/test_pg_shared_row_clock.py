"""Outbox and schedule rows are stamped and compared on the database's clock.

Relays and schedulers on several hosts write and compare the same rows, so a host whose
clock is off must not decide when a claim is stale, a retry ripe or a schedule due. Each
test runs on a database clock it sets (:mod:`tests.support.pg_clock`) and binds the
process's clock somewhere else, so only the database clock can make it pass.

# covers: OutboxQueryPort.claim_pending
# covers: OutboxQueryPort.mark_published
# covers: OutboxQueryPort.mark_retry
# covers: OutboxQueryPort.reclaim_stale_processing
# covers: OutboxAdminPort.oldest_pending_age
# covers: DurableScheduleStorePort.claim_due
# covers: DurableScheduler.tick
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from forze.application.contracts.durable.function import DurableScheduleRecord
from forze.application.contracts.outbox import (
    IntegrationEvent,
    OutboxClaim,
    OutboxSpec,
    StagedOutboxEntry,
    outbox_pass_scope,
)
from forze.application.execution import DepsRegistry, ExecutionRuntime
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze.base.serialization import PydanticModelCodec
from forze.testing import context_from_modules
from forze_kits.integrations.durable import DurableScheduler, resolve_durable_schedule_store
from forze_kits.integrations.outbox._relay_core import relay_outbox_claims
from forze_postgres import rotate_delivery_log
from forze_postgres.adapters.outbox import PostgresOutboxStore
from forze_postgres.adapters.store_schema import outbox_delivery_log_shape, outbox_shape
from forze_postgres.execution.deps import PostgresDepsModule
from forze_postgres.execution.deps.configs import (
    PostgresDurableRunConfig,
    PostgresDurableScheduleConfig,
    PostgresOutboxConfig,
)
from forze_postgres.execution.lifecycle.delivery_retention import partition_name
from forze_postgres.kernel.client import PostgresClient
from forze_postgres.kernel.gateways.base import PostgresQualifiedName
from tests.support.durable_schema import create_durable_table
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table
from tests.support.pg_clock import PgClock, pg_clock

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

_ROUTE = "clocked"
_DB = datetime(2027, 1, 1, tzinfo=UTC)
"""Where the database clock starts."""

_STALE = timedelta(minutes=5)


class _Payload(BaseModel):
    label: str


_SPEC: OutboxSpec[_Payload] = OutboxSpec(name=_ROUTE, codec=PydanticModelCodec(_Payload))


def _app_clock(at: datetime) -> Any:
    """Bind the process's clock to *at*, wherever the database clock is."""

    return bind_time_source(FrozenTimeSource(at))


@pytest_asyncio.fixture
async def clock(pg_client: PostgresClient, postgres_container) -> AsyncIterator[PgClock]:
    dsn = postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")

    async with pg_clock(pg_client, dsn, start=_DB.isoformat()) as moved:
        yield moved


@pytest_asyncio.fixture
async def outbox_table(pg_client: PostgresClient) -> AsyncIterator[str]:
    table = f"outbox_clock_{uuid4().hex[:8]}"
    shape = outbox_shape(PostgresOutboxConfig(relation=UNUSED_RELATION))
    await create_owned_table(pg_client, shape, "public", table)

    yield table

    await pg_client.execute(
        sql.SQL("DROP TABLE IF EXISTS {t}").format(t=sql.Identifier("public", table))
    )


def _store(
    client: PostgresClient,
    table: str,
    *,
    storage: Literal["retain", "consume"] = "retain",
) -> PostgresOutboxStore[_Payload]:
    return PostgresOutboxStore(
        client=client,
        spec=_SPEC,
        config=PostgresOutboxConfig(relation=("public", table), storage=storage),
    )


def _runtime(client: PostgresClient, config: PostgresOutboxConfig) -> ExecutionRuntime:
    module = PostgresDepsModule(client=client, tx={"default"}, outboxes={_ROUTE: config})

    return ExecutionRuntime(deps=DepsRegistry.from_modules(module).freeze())


async def _stage(store: PostgresOutboxStore[_Payload], label: str) -> None:
    event = IntegrationEvent(event_type="demo", payload=_Payload(label=label), event_id=uuid4())
    entry = StagedOutboxEntry(outbox_route=_ROUTE, event=event, payload_json={"label": label})
    assert await store.persist_rows([entry]) == 1


async def _seed(
    client: PostgresClient,
    table: str,
    label: str,
    *,
    created_at: datetime,
    available_at: datetime | None = None,
) -> None:
    await client.execute(
        sql.SQL(
            """
            INSERT INTO {t} (id, outbox_route, event_id, event_type, occurred_at, payload,
                             status, created_at, available_at, attempts)
            VALUES (%s, %s, %s, 'demo', %s, %s, 'pending', %s, %s, 0)
            """
        ).format(t=sql.Identifier("public", table)),
        (
            uuid4(),
            _ROUTE,
            uuid4(),
            created_at,
            Jsonb({"label": label}),
            created_at,
            available_at,
        ),
    )


async def _row(client: PostgresClient, table: str) -> dict[str, Any]:
    rows = await client.fetch_all(
        sql.SQL("SELECT created_at, processing_at, published_at FROM {t}").format(
            t=sql.Identifier("public", table)
        )
    )
    assert len(rows) == 1
    return rows[0]


def _labels(claims: Any) -> list[str]:
    return [claim.payload["label"] for claim in claims]


# ....................... #


async def test_a_relay_whose_clock_runs_ahead_leaves_a_live_claim_alone(
    clock: PgClock, outbox_table: str
) -> None:
    published: list[UUID] = []

    async def publish(claim: OutboxClaim, payload: Any) -> None:
        del payload
        published.append(claim.event_id)

    runtime = _runtime(clock.client, PostgresOutboxConfig(relation=("public", outbox_table)))

    async with runtime.scope():
        ctx = runtime.get_context()
        store = ctx.outbox.query(_SPEC)

        # Relay A, on time, claims the row and is still publishing it.
        with _app_clock(_DB):
            await _stage(store, "live")  # type: ignore[arg-type]
            assert len(await store.claim_pending()) == 1

        # Relay B's clock runs two reclaim windows ahead: the claim is live by the database.
        with _app_clock(_DB + 2 * _STALE):
            ahead = await relay_outbox_claims(
                ctx, outbox_spec=_SPEC, publish_one=publish, reclaim_stale_after=_STALE
            )

        assert (ahead.reclaimed, ahead.published) == (0, 0)

        # Once the database clock passes the window, relay A is taken as gone.
        await clock.advance(_STALE + timedelta(seconds=1))

        with _app_clock(_DB):
            late = await relay_outbox_claims(
                ctx, outbox_spec=_SPEC, publish_one=publish, reclaim_stale_after=_STALE
            )

    assert (late.reclaimed, late.published) == (1, 1)
    assert len(published) == 1


async def test_a_relay_whose_clock_lags_backs_a_retry_off_on_the_database_clock(
    clock: PgClock, outbox_table: str
) -> None:
    async def refuse(claim: OutboxClaim, payload: Any) -> None:
        del claim, payload
        raise RuntimeError("broker down")

    runtime = _runtime(clock.client, PostgresOutboxConfig(relation=("public", outbox_table)))
    backoff = timedelta(minutes=1)

    async with runtime.scope():
        ctx = runtime.get_context()
        store = ctx.outbox.query(_SPEC)

        async def relay() -> Any:
            return await relay_outbox_claims(
                ctx,
                outbox_spec=_SPEC,
                publish_one=refuse,
                retry_base_delay=backoff,
                retry_max_backoff=backoff,
            )

        # An hour behind, the process would set a retry that is already ripe.
        with _app_clock(_DB - timedelta(hours=1)):
            await _stage(store, "refused")  # type: ignore[arg-type]
            assert (await relay()).retried == 1
            assert (await relay()).claimed == 0

        await clock.advance(backoff + timedelta(seconds=1))

        with _app_clock(_DB - timedelta(hours=1)):
            assert (await relay()).claimed == 1


async def test_staging_claiming_and_publishing_stamp_the_database_clock(
    clock: PgClock, outbox_table: str
) -> None:
    store = _store(clock.client, outbox_table)

    with _app_clock(_DB - timedelta(days=1)):
        await _stage(store, "x")
        assert (await _row(clock.client, outbox_table))["created_at"] == _DB

        await clock.advance(timedelta(seconds=1))
        [claim] = await store.claim_pending()
        assert (await _row(clock.client, outbox_table))["processing_at"] == _DB + timedelta(
            seconds=1
        )

        await clock.advance(timedelta(seconds=1))
        assert await store.mark_published([claim.id]) == 1
        assert (await _row(clock.client, outbox_table))["published_at"] == _DB + timedelta(
            seconds=2
        )


_BEFORE_DST = datetime(2027, 3, 27, 12, 0, tzinfo=UTC)
"""Noon UTC the day before Berlin moves its clocks forward an hour."""


@pytest.mark.parametrize("operation", ["retry", "reclaim"])
async def test_a_day_long_window_is_24_hours_across_a_dst_change(
    pg_client: PostgresClient, postgres_container, outbox_table: str, operation: str
) -> None:
    # Postgres adds a day-based interval in the session's time zone, so a day there can be 23
    # hours long; a window is elapsed time.
    dsn = postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")

    async with pg_clock(
        pg_client, dsn, start=_BEFORE_DST.isoformat(), time_zone="Europe/Berlin"
    ) as berlin:
        store = _store(berlin.client, outbox_table)
        await _seed(berlin.client, outbox_table, "row", created_at=_BEFORE_DST)

        async with outbox_pass_scope(store):
            (claim,) = await store.claim_pending()

        if operation == "retry":
            await store.mark_retry([claim.id], attempts=1, available_in=timedelta(days=1))
            available_at = await berlin.client.fetch_value(
                sql.SQL("SELECT available_at FROM {t}").format(
                    t=sql.Identifier("public", outbox_table)
                )
            )

            assert available_at == _BEFORE_DST + timedelta(hours=24)

        else:
            await berlin.advance(timedelta(hours=23, minutes=30))

            assert await store.reclaim_stale_processing(stale_after=timedelta(days=1)) == 0


@pytest.mark.parametrize("storage", ["retain", "consume"])
async def test_a_retry_ripens_on_the_database_clock(
    clock: PgClock, outbox_table: str, storage: Literal["retain", "consume"]
) -> None:
    store = _store(clock.client, outbox_table, storage=storage)
    await _seed(
        clock.client, outbox_table, "ripe", created_at=_DB, available_at=_DB - timedelta(seconds=1)
    )
    await _seed(
        clock.client,
        outbox_table,
        "later",
        created_at=_DB + timedelta(seconds=1),
        available_at=_DB + timedelta(minutes=1),
    )

    async def claim() -> list[str]:
        async with outbox_pass_scope(store):
            return _labels(await store.claim_pending())

    held = [] if storage == "retain" else ["ripe"]  # a consume claim leaves its rows pending

    # A clock an hour behind would hold the ripe row back; one an hour ahead would take the
    # row still backing off.
    with _app_clock(_DB - timedelta(hours=1)):
        assert await claim() == ["ripe"]

    with _app_clock(_DB + timedelta(hours=1)):
        assert await claim() == held

    await clock.advance(timedelta(minutes=1))
    assert await claim() == [*held, "later"]


async def test_an_in_order_claim_stops_at_a_row_waiting_by_the_database_clock(
    clock: PgClock, outbox_table: str
) -> None:
    store = _store(clock.client, outbox_table, storage="consume")
    await _seed(
        clock.client, outbox_table, "ripe", created_at=_DB, available_at=_DB - timedelta(seconds=1)
    )
    await _seed(
        clock.client,
        outbox_table,
        "waiting",
        created_at=_DB + timedelta(seconds=1),
        available_at=_DB + timedelta(minutes=1),
    )
    await _seed(clock.client, outbox_table, "behind", created_at=_DB + timedelta(seconds=2))

    with _app_clock(_DB - timedelta(hours=1)):
        async with outbox_pass_scope(store, in_order=True):
            assert _labels(await store.claim_pending()) == ["ripe"]


async def test_oldest_pending_age_is_measured_on_the_database_clock(
    clock: PgClock, outbox_table: str
) -> None:
    await _seed(clock.client, outbox_table, "x", created_at=_DB - timedelta(seconds=30))

    with _app_clock(_DB - timedelta(days=1)):
        age = await _store(clock.client, outbox_table).oldest_pending_age()

    assert age == timedelta(seconds=30)


async def test_a_delivery_lands_in_the_partition_the_database_clock_names(
    clock: PgClock, pg_client: PostgresClient, outbox_table: str
) -> None:
    log = f"outbox_log_{uuid4().hex[:8]}"
    shape = outbox_delivery_log_shape(
        PostgresOutboxConfig(
            relation=UNUSED_RELATION, storage="consume", delivery_log=UNUSED_RELATION
        )
    )
    await create_owned_table(pg_client, shape, "public", log, default_partition=False)

    try:
        # The rotation makes the partitions on the database clock, and no DEFAULT catches
        # a row stamped outside them.
        await rotate_delivery_log(
            clock.client,
            PostgresQualifiedName("public", log),
            period="day",
            ahead=1,
            retention=timedelta(days=3),
            lock_timeout=timedelta(seconds=5),
        )

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            del claim, payload

        config = PostgresOutboxConfig(
            relation=("public", outbox_table), storage="consume", delivery_log=("public", log)
        )
        runtime = _runtime(clock.client, config)

        with _app_clock(_DB - timedelta(days=1)):
            async with runtime.scope():
                ctx = runtime.get_context()
                await _stage(ctx.outbox.query(_SPEC), "x")  # type: ignore[arg-type]
                result = await relay_outbox_claims(
                    ctx, outbox_spec=_SPEC, publish_one=publish, reclaim_stale_after=None
                )

        assert result.published == 1

        [row] = await pg_client.fetch_all(
            sql.SQL("SELECT published_at, tableoid::regclass::text AS part FROM {t}").format(
                t=sql.Identifier("public", log)
            )
        )
        assert row["published_at"] == _DB
        assert row["part"].split(".")[-1].strip('"') == partition_name(log, _DB, "day")

    finally:
        await pg_client.execute(
            sql.SQL("DROP TABLE IF EXISTS {t}").format(t=sql.Identifier("public", log))
        )


# ....................... #


@pytest_asyncio.fixture
async def durable_tables(pg_client: PostgresClient) -> tuple[str, str]:
    suffix = uuid4().hex[:8]
    run_table, schedule_table = f"durable_run_{suffix}", f"durable_schedule_{suffix}"
    await create_durable_table(pg_client, "run", "public", run_table)
    await create_durable_table(pg_client, "schedule", "public", schedule_table)

    return run_table, schedule_table


async def test_a_schedule_falls_due_on_the_database_clock(
    clock: PgClock, durable_tables: tuple[str, str]
) -> None:
    run_table, schedule_table = durable_tables
    ctx = context_from_modules(
        PostgresDepsModule(
            client=clock.client,
            durable_run=PostgresDurableRunConfig(relation=("public", run_table)),
            durable_schedule=PostgresDurableScheduleConfig(relation=("public", schedule_table)),
        )
    )
    schedules = resolve_durable_schedule_store(ctx)
    scheduler = DurableScheduler()

    def record(schedule_id: str, next_fire_at: datetime) -> DurableScheduleRecord:
        return DurableScheduleRecord(
            schedule_id=schedule_id, name="fn", cron="* * * * *", next_fire_at=next_fire_at
        )

    await schedules.put(record("due", _DB - timedelta(minutes=30)))
    await schedules.put(record("early", _DB + timedelta(minutes=30)))

    # An hour behind, the process would fire "due" late; an hour ahead, "early" too soon.
    with _app_clock(_DB - timedelta(hours=1)):
        assert await scheduler.tick(ctx) == 1

    fired = await schedules.load("due")
    assert fired is not None
    # On from the database's instant: the occurrences it missed are skipped, not fired one
    # per tick from the process's own past.
    assert fired.next_fire_at == _DB + timedelta(minutes=1)

    with _app_clock(_DB - timedelta(hours=1)):
        assert await scheduler.tick(ctx) == 0

    with _app_clock(_DB + timedelta(hours=1)):
        assert await scheduler.tick(ctx) == 0  # neither "due" at 00:01 nor "early"

    await clock.advance(timedelta(minutes=1))

    # An hour ahead, the process would skip the hour of occurrences still to come.
    with _app_clock(_DB + timedelta(hours=1)):
        assert await scheduler.tick(ctx) == 1

    fired = await schedules.load("due")
    assert fired is not None and fired.next_fire_at == _DB + timedelta(minutes=2)

    early = await schedules.load("early")
    assert early is not None and early.next_fire_at == _DB + timedelta(minutes=30)
