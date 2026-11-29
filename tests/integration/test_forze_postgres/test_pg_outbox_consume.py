"""Integration tests for the Postgres outbox's consume storage.

A relay pass runs in one transaction: the claim locks its rows without updating them, a
published row is deleted at its mark, and a pass that fails rolls back whole.

# covers: TransactionalOutboxPasses.pass_scope
# covers: OutboxQueryPort.claim_pending
# covers: OutboxQueryPort.mark_published
# covers: OutboxQueryPort.mark_retry
# covers: OutboxQueryPort.mark_failed
# covers: OutboxQueryPort.requeue_failed
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from typing import Any, Literal
from unittest.mock import MagicMock, patch
from urllib.parse import quote
from uuid import UUID, uuid4

import pytest
from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from forze.application.contracts.dlock import DistributedLockSpec
from forze.application.contracts.outbox import (
    IntegrationEvent,
    OutboxClaim,
    OutboxSpec,
    StagedOutboxEntry,
)
from forze.application.contracts.queue import QueueSpec
from forze.application.execution import DepsRegistry, ExecutionRuntime
from forze.application.execution.context import ExecutionContext
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze.base.serialization import PydanticModelCodec
from forze_kits.integrations.outbox import OutboxRelay, outbox_relay_background_lifecycle_step
from forze_kits.integrations.outbox._relay_core import relay_outbox_claims
from forze_kits.integrations.outbox.lifecycle import _OutboxRelayBackgroundStartup
from forze_kits.lifecycle import LeadershipSpec, Term, leadership_lifecycle_step
from forze_mock import MockDepsModule
from forze_mock.adapters import MockState
from forze_mock.adapters.queue import MockQueueAdapter
from forze_postgres.adapters.store_schema import (
    dlock_shape,
    outbox_delivery_log_shape,
    outbox_shape,
)
from forze_postgres.execution.deps import PostgresDepsModule
from forze_postgres.execution.deps.configs import (
    PostgresDistributedLockConfig,
    PostgresOutboxConfig,
)
from forze_postgres.kernel.client import PostgresClient, PostgresConfig
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table

# ----------------------- #

_ROUTE = "consume"


class _Payload(BaseModel):
    label: str


_CODEC = PydanticModelCodec(_Payload)
_SPEC: OutboxSpec[_Payload] = OutboxSpec(name=_ROUTE, codec=_CODEC)
_QUEUE = QueueSpec(name="relay", codec=_CODEC)


@pytest.fixture
async def outbox_table(pg_client: PostgresClient) -> AsyncIterator[str]:
    """A fresh outbox table with the declared unique key and claim index.

    It is the ``retain`` shape, so it serves routes in both storage modes; the tests of a
    table moved over to ``consume`` drop its columns themselves.
    """

    table = f"outbox_consume_{uuid4().hex[:8]}"
    ident = sql.Identifier("public", table)
    shape = outbox_shape(PostgresOutboxConfig(relation=UNUSED_RELATION))

    await create_owned_table(pg_client, shape, "public", table)

    yield table

    await pg_client.execute(sql.SQL("DROP TABLE IF EXISTS {t}").format(t=ident))


@pytest.fixture
async def make_log(pg_client: PostgresClient) -> AsyncIterator[Callable[..., Awaitable[str]]]:
    """Delivery logs as forze declares them: partitioned on publish time."""

    made: list[str] = []
    shape = outbox_delivery_log_shape(
        PostgresOutboxConfig(
            relation=UNUSED_RELATION, storage="consume", delivery_log=UNUSED_RELATION
        )
    )

    async def make(*, default_partition: bool) -> str:
        table = f"outbox_log_{uuid4().hex[:8]}"
        made.append(table)
        await create_owned_table(
            pg_client, shape, "public", table, default_partition=default_partition
        )

        return table

    yield make

    for table in made:
        await pg_client.execute(
            sql.SQL("DROP TABLE IF EXISTS {t}").format(t=sql.Identifier("public", table))
        )


def _runtime(
    client: PostgresClient,
    table: str,
    state: MockState | None = None,
    *,
    storage: Literal["retain", "consume"] = "consume",
    **config: Any,
) -> ExecutionRuntime:
    module = PostgresDepsModule(
        client=client,
        tx={"default"},
        outboxes={
            _ROUTE: PostgresOutboxConfig(relation=("public", table), storage=storage, **config)
        },
    )
    registry = DepsRegistry.from_modules(module)

    if state is not None:
        # The mock serves only what Postgres does not: the queue the relay publishes to.
        registry = registry.with_modules(MockDepsModule(state=state))

    return ExecutionRuntime(deps=registry.freeze())


async def _stage(
    ctx: ExecutionContext,
    labels: Sequence[str],
    *,
    event_id: UUID | None = None,
    tenant_id: UUID | None = None,
) -> None:
    """Persist each event on its own, so its ``created_at`` orders it after the last one."""

    store = ctx.outbox.query(_SPEC)

    for label in labels:
        event = IntegrationEvent(
            event_type="demo.created",
            payload=_Payload(label=label),
            event_id=event_id or uuid4(),
            tenant_id=tenant_id,
        )
        entry = StagedOutboxEntry(outbox_route=_ROUTE, event=event, payload_json={"label": label})
        assert await store.persist_rows([entry]) == 1


async def _rows(client: PostgresClient, table: str) -> dict[str, dict[str, Any]]:
    rows = await client.fetch_all(
        sql.SQL(
            "SELECT payload->>'label' AS label, status, attempts, available_at, last_error FROM {t}"
        ).format(t=sql.Identifier("public", table))
    )
    return {str(row["label"]): row for row in rows}


async def _logged(client: PostgresClient, table: str) -> list[dict[str, Any]]:
    return await client.fetch_all(
        sql.SQL(
            "SELECT id, outbox_route, event_id, tenant_id, published_at FROM {t} "
            "ORDER BY published_at"
        ).format(t=sql.Identifier("public", table))
    )


def _queued(state: MockState) -> list[str]:
    return [entry.message.payload.label for entry in state.queues.get("relay", {}).get("relay", [])]


async def _publish_ok(claim: OutboxClaim, payload: Any) -> None:
    del claim, payload


async def _relay(ctx: ExecutionContext, publish_one: Any, **kwargs: Any) -> Any:
    kwargs.setdefault("reclaim_stale_after", None)
    return await relay_outbox_claims(ctx, outbox_spec=_SPEC, publish_one=publish_one, **kwargs)


@asynccontextmanager
async def _single_connection_client(
    postgres_container: Any, session: dict[str, str] | None = None
) -> AsyncIterator[PostgresClient]:
    """One pooled connection; *session* settings go in the DSN's ``options``, as a role's would."""

    url = postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")

    if session:
        url += "?options=" + quote(
            " ".join(f"-c {name}={value}" for name, value in session.items())
        )

    client = PostgresClient()
    await client.initialize(dsn=url, config=PostgresConfig(min_size=1, max_size=1))

    try:
        yield client

    finally:
        await client.close()


# ....................... #


@pytest.mark.integration
class TestConsumeWrites:
    async def test_a_first_try_publish_inserts_and_deletes_and_never_updates(
        self, postgres_container: Any, outbox_table: str
    ) -> None:
        labels = [f"e{i:02d}" for i in range(12)]
        state = MockState()

        # One connection, so one backend holds every count and flushes them on request.
        async with _single_connection_client(postgres_container) as client:
            runtime = _runtime(client, outbox_table, state)

            async with runtime.scope():
                ctx = runtime.get_context()
                await _stage(ctx, labels)
                result = await OutboxRelay(outbox_spec=_SPEC, reclaim_stale_after=None).to_queue(
                    ctx, _QUEUE
                )

            await client.execute("SELECT pg_stat_force_next_flush()")
            stats = await client.fetch_one(
                "SELECT n_tup_ins, n_tup_upd, n_tup_del FROM pg_stat_user_tables "
                "WHERE relname = %s",
                (outbox_table,),
            )

        assert result.published == len(labels)
        assert stats == {"n_tup_ins": 12, "n_tup_upd": 0, "n_tup_del": 12}
        assert _queued(state) == labels

    async def test_each_mark_matches_exactly_the_rows_it_was_given(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["published", "retried", "parked", "untouched"])
            store = ctx.outbox.query(_SPEC)

            async with store.pass_scope():
                by_label = {
                    claim.payload["label"]: claim.id for claim in await store.claim_pending()
                }
                marks = (
                    await store.mark_published([by_label["published"]]),
                    await store.mark_retry(
                        [by_label["retried"]],
                        attempts=1,
                        available_at=utcnow() + timedelta(hours=1),
                        error="broker down",
                    ),
                    await store.mark_failed([by_label["parked"]], error="poison"),
                )

            rows = await _rows(pg_client, outbox_table)

        assert marks == (1, 1, 1)
        assert "published" not in rows
        assert rows["retried"]["status"] == "pending" and rows["retried"]["attempts"] == 1
        assert rows["parked"]["status"] == "failed" and rows["parked"]["last_error"] == "poison"
        assert rows["untouched"]["attempts"] == 0 and rows["untouched"]["last_error"] is None

    async def test_a_claim_outside_a_transaction_is_refused(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a"])

            with pytest.raises(CoreException) as caught:
                await ctx.outbox.query(_SPEC).claim_pending()

            rows = await _rows(pg_client, outbox_table)

        assert caught.value.code == "outbox_claim_outside_transaction"
        assert rows["a"]["status"] == "pending"


# ....................... #


@pytest.mark.integration
class TestConsumePerRowFailures:
    async def test_one_row_failing_never_aborts_its_batch(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            if payload.label == "raises":
                raise RuntimeError("broker down")

            if payload.label == "slow":
                await asyncio.sleep(30)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["ok-1", "raises", "slow", "ok-2"])
            # A payload the codec cannot decode is poison.
            await pg_client.execute(
                sql.SQL("UPDATE {t} SET payload = %s WHERE payload->>'label' = 'ok-2'").format(
                    t=sql.Identifier("public", outbox_table)
                ),
                (Jsonb({"label": 7, "shape": "wrong"}),),
            )
            result = await asyncio.wait_for(
                _relay(ctx, publish, publish_timeout=timedelta(milliseconds=200)),
                timeout=20,
            )
            rows = await _rows(pg_client, outbox_table)

        assert (result.published, result.retried, result.failed) == (1, 2, 1)
        assert "ok-1" not in rows
        for label in ("raises", "slow"):
            assert rows[label]["status"] == "pending"
            assert rows[label]["attempts"] == 1
            assert rows[label]["available_at"] is not None
        # Both share one retry slot, so they share its error: "broker down (+1 more)".
        assert rows["slow"]["last_error"] == rows["raises"]["last_error"]
        poison = next(row for label, row in rows.items() if label not in ("raises", "slow"))
        assert poison["status"] == "failed" and poison["attempts"] == 0

    async def test_a_row_failing_every_publish_is_parked_at_max_attempts(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            raise RuntimeError("broker down")

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["poison"])
            passes = 0

            # Bounded: a row that never parks would otherwise loop here for the whole timeout.
            for _ in range(5):
                passes += 1
                result = await _relay(
                    ctx,
                    publish,
                    max_attempts=3,
                    retry_base_delay=timedelta(milliseconds=5),
                    retry_max_backoff=timedelta(milliseconds=10),
                )

                if result.failed:
                    break

                await asyncio.sleep(0.03)

            rows = await _rows(pg_client, outbox_table)

        assert passes == 3
        assert rows["poison"]["status"] == "failed"
        assert rows["poison"]["attempts"] == 2  # parking does not bump the counter


# ....................... #


_TIMEOUTS = ("statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout")


@pytest.mark.integration
class TestConsumePassBounds:
    @pytest.mark.parametrize(
        ("session", "in_pass"),
        [
            # Stricter than the pass (1 s, 1 s, 5 s + 1 s): the session's own values hold.
            (("300ms", "200ms", "2s"), ("300ms", "200ms", "2s")),
            # Looser, or unlimited: the pass's values apply.
            (("1min", "1min", "1h"), ("1s", "1s", "6s")),
            (("0", "0", "0"), ("1s", "1s", "6s")),
        ],
    )
    async def test_a_pass_tightens_the_session_timeouts_and_never_loosens_them(
        self,
        postgres_container: Any,
        outbox_table: str,
        session: tuple[str, str, str],
        in_pass: tuple[str, str, str],
    ) -> None:
        settings = dict(zip(_TIMEOUTS, session, strict=True))

        async with _single_connection_client(postgres_container, settings) as client:
            runtime = _runtime(client, outbox_table)

            async with runtime.scope():
                store = runtime.get_context().outbox.query(_SPEC)

                async with store.pass_scope():
                    shown = tuple([await client.fetch_value(f"SHOW {name}") for name in _TIMEOUTS])

                after = tuple([await client.fetch_value(f"SHOW {name}") for name in _TIMEOUTS])

        assert shown == in_pass
        assert after == session  # transaction-local: the session's values are back

    async def test_a_stricter_session_statement_timeout_still_cuts_a_pass_statement(
        self, postgres_container: Any, outbox_table: str
    ) -> None:
        async with _single_connection_client(
            postgres_container, {"statement_timeout": "300ms"}
        ) as client:
            runtime = _runtime(client, outbox_table)

            async with runtime.scope():
                store = runtime.get_context().outbox.query(_SPEC)

                with pytest.raises(CoreException) as caught:
                    async with store.pass_scope():
                        await client.execute("SELECT pg_sleep(0.8)")

        # The pass alone allows 1 s, which a 0.8 s sleep fits, so the statement is cut only
        # because the session's stricter 300 ms still holds. Asserted on the cancel itself,
        # not on elapsed time, which a loaded runner stretches.
        assert "query canceled" in str(caught.value)

    async def test_a_pass_stops_at_its_deadline_and_commits_what_it_published(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table, pass_deadline=timedelta(milliseconds=500))

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            if payload.label == "e1":
                await asyncio.sleep(30)  # a destination slower than the pass allows

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0", "e1", "e2", "e3"])
            started = time.monotonic()
            result = await asyncio.wait_for(_relay(ctx, publish), timeout=20)
            elapsed = time.monotonic() - started
            rows = await _rows(pg_client, outbox_table)

        assert elapsed < 5
        assert (result.published, result.retried) == (1, 1)
        assert "e0" not in rows
        assert rows["e1"]["attempts"] == 1
        assert rows["e1"]["last_error"].startswith("publish timed out")
        for label in ("e2", "e3"):
            assert rows[label]["status"] == "pending"
            assert rows[label]["attempts"] == 0 and rows[label]["last_error"] is None

    async def test_a_mark_blocked_on_a_lock_fails_at_the_statement_timeout(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(
            pg_client, outbox_table, pass_statement_timeout=timedelta(milliseconds=300)
        )
        locked = asyncio.Event()
        release = asyncio.Event()

        async def hold_share_lock() -> None:
            # Its own root transaction on its own connection, not the pass's.
            async with pg_client.detached(), pg_client.transaction():
                await pg_client.execute(
                    sql.SQL("LOCK TABLE {t} IN SHARE MODE").format(
                        t=sql.Identifier("public", outbox_table)
                    )
                )
                locked.set()
                await release.wait()

        holder: asyncio.Task[None] | None = None

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            nonlocal holder

            if holder is None:
                holder = asyncio.create_task(hold_share_lock())
                await locked.wait()

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0", "e1"])
            started = time.monotonic()

            try:
                with pytest.raises(CoreException):
                    await asyncio.wait_for(_relay(ctx, publish), timeout=20)

                elapsed = time.monotonic() - started

            finally:
                release.set()

                if holder is not None:
                    await holder

            rows = await _rows(pg_client, outbox_table)

        # The delete waited for the lock no longer than the timeout, then the pass rolled back.
        assert elapsed < 3
        assert [rows[label]["status"] for label in ("e0", "e1")] == ["pending", "pending"]

    async def test_a_stalled_pass_is_cut_off_by_the_idle_timeout(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(
            pg_client,
            outbox_table,
            pass_deadline=timedelta(milliseconds=300),
            pass_statement_timeout=timedelta(milliseconds=200),
        )
        pids: list[int] = []

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            pids.append(int(await pg_client.fetch_value("SELECT pg_backend_pid()")))
            time.sleep(1.5)  # noqa: ASYNC251 — a blocked loop: nothing yields, nothing commits

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0", "e1"])

            with pytest.raises(CoreException):
                await asyncio.wait_for(_relay(ctx, publish), timeout=20)

            alive = await pg_client.fetch_value(
                "SELECT count(*) FROM pg_stat_activity WHERE pid = %s", (pids[0],)
            )
            rows = await _rows(pg_client, outbox_table)

        # The server ended the session, so the pass's locks and delete went with it.
        assert alive == 0
        assert [rows[label]["status"] for label in ("e0", "e1")] == ["pending", "pending"]


# ....................... #


@pytest.mark.integration
class TestConsumeCrashesAndConcurrency:
    async def test_a_relay_killed_mid_pass_leaves_its_rows_for_the_next(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)
        in_pass = asyncio.Event()
        pids: list[int] = []

        async def hang(claim: OutboxClaim, payload: Any) -> None:
            if not pids:
                pids.append(int(await pg_client.fetch_value("SELECT pg_backend_pid()")))
                in_pass.set()

            await asyncio.Event().wait()

        published: list[str] = []

        async def record(claim: OutboxClaim, payload: Any) -> None:
            published.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0", "e1", "e2"])
            dying = asyncio.create_task(_relay(ctx, hang))
            await asyncio.wait_for(in_pass.wait(), timeout=10)

            # The process dies between its claim and its commit: its connection drops.
            async with pg_client.detached():
                killed = await pg_client.fetch_value("SELECT pg_terminate_backend(%s)", (pids[0],))

            dying.cancel()

            with suppress(asyncio.CancelledError, Exception):
                await dying

            pending = await _rows(pg_client, outbox_table)
            result = await _relay(ctx, record)

        assert killed is True
        assert dying.cancelled() or dying.exception() is not None
        assert [pending[label]["status"] for label in ("e0", "e1", "e2")] == ["pending"] * 3
        assert result.published == 3
        assert published == ["e0", "e1", "e2"]

    async def test_two_relays_take_disjoint_batches_and_each_keeps_creation_order(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)
        labels = [f"e{i}" for i in range(6)]
        first_claimed = asyncio.Event()
        second_done = asyncio.Event()
        seen: dict[str, list[str]] = {"first": [], "second": []}

        async def first(claim: OutboxClaim, payload: Any) -> None:
            seen["first"].append(payload.label)
            first_claimed.set()
            await second_done.wait()  # hold the pass, and its row locks, open

        async def second(claim: OutboxClaim, payload: Any) -> None:
            seen["second"].append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, labels)
            held = asyncio.create_task(_relay(ctx, first, limit=3))
            await asyncio.wait_for(first_claimed.wait(), timeout=10)

            try:
                other = await asyncio.wait_for(_relay(ctx, second, limit=3), timeout=10)

            finally:
                second_done.set()

            held_result = await asyncio.wait_for(held, timeout=10)
            rows = await _rows(pg_client, outbox_table)

        assert (held_result.published, other.published) == (3, 3)
        assert set(seen["first"]).isdisjoint(seen["second"])
        assert seen["first"] == labels[:3] and seen["second"] == labels[3:]
        assert rows == {}

    async def test_an_outer_transaction_that_rolls_back_leaves_every_row_pending(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)

        class _FenceLost(Exception):
            pass

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0", "e1"])
            timeouts: list[Any] = []

            with pytest.raises(_FenceLost):
                async with ctx.tx_ctx.scope("default"):
                    await pg_client.execute("SET LOCAL statement_timeout = 7000")
                    result = await _relay(ctx, _publish_ok)
                    # The nested pass set nothing: the caller's own limit is still in force.
                    timeouts.append(await pg_client.fetch_value("SHOW statement_timeout"))
                    raise _FenceLost

            rows = await _rows(pg_client, outbox_table)

        assert result.published == 2
        assert timeouts == ["7s"]
        assert [rows[label]["status"] for label in ("e0", "e1")] == ["pending", "pending"]


# ....................... #


@pytest.mark.integration
class TestConsumeInOrder:
    async def test_a_new_pass_never_relays_past_one_still_in_flight(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # A handover the lease cannot settle: the old leader's pass is still publishing — it
        # was paused, its batch was slow, or the lock backend lost the lease — when the new
        # leader's first pass starts.
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []
        stalled = asyncio.Event()
        resume = asyncio.Event()

        async def old_leader(claim: OutboxClaim, payload: Any) -> None:
            if payload.label == "a1":
                stalled.set()
                await resume.wait()

            sent.append(payload.label)

        async def new_leader(claim: OutboxClaim, payload: Any) -> None:
            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0", "a1", "a2"])
            old = asyncio.create_task(_relay(ctx, old_leader, in_order=True))
            await asyncio.wait_for(stalled.wait(), timeout=10)
            await _stage(ctx, ["b0", "b1"])
            new = asyncio.create_task(_relay(ctx, new_leader, in_order=True))
            await asyncio.sleep(0.3)  # time for the new pass to relay, were it free to
            resume.set()
            await asyncio.wait_for(asyncio.gather(old, new), timeout=10)

        assert sent == ["a0", "a1", "a2", "b0", "b1"]

    async def test_a_lease_lost_mid_pass_hands_the_route_over_in_order(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # The documented single relay: a leadership body that checks its lease before each
        # pass. The old leader's pass stalls on a publish, the lease lapses under it, and the
        # new leader starts relaying before the old one's renewal finds the lease gone.
        lease_table = f"lease_{uuid4().hex[:8]}"
        lease_shape = dlock_shape(PostgresDistributedLockConfig(relation=UNUSED_RELATION))
        await create_owned_table(pg_client, lease_shape, "public", lease_table)
        lease = LeadershipSpec(
            lock=DistributedLockSpec(name="relay-lease", ttl=timedelta(seconds=3)),
            key=_ROUTE,
            renew_every=timedelta(seconds=1),
            campaign_every=timedelta(milliseconds=100),
            margin=timedelta(milliseconds=200),
            yield_grace=timedelta(milliseconds=500),
            release_timeout=timedelta(milliseconds=500),
            verify=True,
        )
        sent: list[str] = []
        stalled = asyncio.Event()

        def replica(name: str) -> tuple[ExecutionRuntime, Any]:
            module = PostgresDepsModule(
                client=pg_client,
                tx={"default"},
                outboxes={
                    _ROUTE: PostgresOutboxConfig(
                        relation=("public", outbox_table),
                        storage="consume",
                        pass_statement_timeout=timedelta(seconds=3),
                    )
                },
                dlocks={
                    "relay-lease": PostgresDistributedLockConfig(relation=("public", lease_table))
                },
            )

            async def publish(claim: OutboxClaim, payload: Any) -> None:
                if name == "old" and payload.label == "a1":
                    stalled.set()
                    await asyncio.Event().wait()  # a publish that never answers

                sent.append(payload.label)

            async def lead(ctx: ExecutionContext, term: Term) -> None:
                while await term.held():
                    await _relay(ctx, publish, in_order=True)
                    await asyncio.sleep(0.05)

            step = leadership_lifecycle_step(lease, owner=name, lead=lead, step_id=name)

            return ExecutionRuntime(deps=DepsRegistry.from_modules(module).freeze()), step

        (old_runtime, old_step), (new_runtime, new_step) = replica("old"), replica("new")

        async with old_runtime.scope(), new_runtime.scope():
            old_ctx, new_ctx = old_runtime.get_context(), new_runtime.get_context()

            try:
                await _stage(old_ctx, ["a0", "a1", "a2"])
                await old_step.startup(old_ctx)
                await asyncio.wait_for(stalled.wait(), timeout=10)
                await _stage(old_ctx, ["b0", "b1"])
                # The lease lapses where the old leader cannot see it until it next renews.
                await pg_client.execute(
                    sql.SQL("UPDATE {t} SET owner = NULL, expires_at = NULL").format(
                        t=sql.Identifier("public", lease_table)
                    )
                )
                await new_step.startup(new_ctx)

                async with asyncio.timeout(10):
                    while not {"a2", "b1"} <= set(sent):
                        await asyncio.sleep(0.05)

            finally:
                await asyncio.gather(
                    old_ctx.drainables.stop_all(grace=5), new_ctx.drainables.stop_all(grace=5)
                )
                await pg_client.execute(
                    sql.SQL("DROP TABLE IF EXISTS {t}").format(
                        t=sql.Identifier("public", lease_table)
                    )
                )

        # At-least-once: the old leader's a0 rolled back with its pass and went again. A
        # consumer deduplicating on event id sees the staging order.
        assert list(dict.fromkeys(sent)) == ["a0", "a1", "a2", "b0", "b1"]

    async def test_a_waiting_pass_gives_up_at_its_lock_timeout_and_claims_nothing(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(
            pg_client, outbox_table, pass_statement_timeout=timedelta(milliseconds=300)
        )
        sent: list[str] = []
        stalled = asyncio.Event()
        resume = asyncio.Event()

        async def old_leader(claim: OutboxClaim, payload: Any) -> None:
            stalled.set()
            await resume.wait()
            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0", "b0"])
            old = asyncio.create_task(_relay(ctx, old_leader, limit=1, in_order=True))
            await asyncio.wait_for(stalled.wait(), timeout=10)
            started = time.monotonic()

            try:
                with pytest.raises(CoreException):
                    await asyncio.wait_for(_relay(ctx, _publish_ok, in_order=True), timeout=20)

                elapsed = time.monotonic() - started

            finally:
                resume.set()
                await asyncio.wait_for(old, timeout=10)

            rows = await _rows(pg_client, outbox_table)

        assert elapsed < 3
        assert sent == ["a0"]
        assert rows["b0"]["status"] == "pending"

    async def test_a_refused_publish_holds_back_the_rest_of_its_batch(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []
        refusals = ["a1"]

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            if payload.label in refusals:
                refusals.remove(payload.label)
                raise RuntimeError("broker down")

            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0", "a1", "a2"])
            first = await _relay(ctx, publish, in_order=True)
            held = await _rows(pg_client, outbox_table)
            second = await _relay(ctx, publish, in_order=True)

        assert (first.claimed, first.published, first.retried) == (3, 1, 1)
        # The refused row counts its attempt and stays claimable at once; a2 is untouched.
        assert {label: (row["attempts"], row["available_at"]) for label, row in held.items()} == {
            "a1": (1, None),
            "a2": (0, None),
        }
        assert second.published == 2
        assert sent == ["a0", "a1", "a2"]

    async def test_rows_of_one_flush_go_in_staging_order_whatever_their_place_on_disk(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # One flush stamps every row with one created_at. Rows placed out of staging order on
        # disk, as an update that cannot stay on its page or reused space leaves them, must
        # still be claimed in staging order.
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []
        ident = sql.Identifier("public", outbox_table)

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            entries = [
                StagedOutboxEntry(
                    outbox_route=_ROUTE,
                    event=IntegrationEvent(
                        event_type="demo.created", payload=_Payload(label=label), event_id=uuid4()
                    ),
                    payload_json={"label": label},
                )
                for label in ("a0", "a1", "a2")
            ]
            assert await ctx.outbox.query(_SPEC).persist_rows(entries) == 3
            await pg_client.execute(
                sql.SQL(
                    "WITH moved AS (DELETE FROM {t} WHERE payload->>'label' = 'a0' RETURNING *) "
                    "INSERT INTO {t} SELECT * FROM moved"
                ).format(t=ident)
            )

            for _ in range(3):
                await _relay(ctx, publish, in_order=True, limit=1)

        assert sent == ["a0", "a1", "a2"]

    async def test_a_row_waiting_out_a_backoff_holds_back_the_rows_behind_it(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # An ordinary relay rescheduled a0 before the route was relayed in order.
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []
        ident = sql.Identifier("public", outbox_table)

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0", "a1", "a2"])
            await pg_client.execute(
                sql.SQL(
                    "UPDATE {t} SET attempts = 1, available_at = now() + interval '1 hour' "
                    "WHERE payload->>'label' = 'a0'"
                ).format(t=ident)
            )
            waiting = await _relay(ctx, publish, in_order=True)
            await pg_client.execute(
                sql.SQL("UPDATE {t} SET available_at = now() - interval '1 second'").format(t=ident)
            )
            due = await _relay(ctx, publish, in_order=True)

        assert (waiting.claimed, waiting.published) == (0, 0)
        assert due.published == 3
        assert sent == ["a0", "a1", "a2"]

    async def test_a_parked_row_is_committed_before_any_row_behind_it_is_published(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            if payload.label == "a1":
                raise RuntimeError("message too large")

            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a1", "a2"])

            # A pass that published a row behind a parked one and then failed to commit would
            # roll the parking back: a1 would be pending again behind an a2 already sent.
            with (
                patch(
                    "forze_postgres.adapters.outbox.PostgresOutboxStore.mark_published",
                    side_effect=RuntimeError("connection lost"),
                ),
                suppress(RuntimeError),
            ):
                await _relay(ctx, publish, in_order=True, max_attempts=1)

            rows = await _rows(pg_client, outbox_table)

        assert sent == []
        assert {label: row["status"] for label, row in rows.items()} == {
            "a1": "failed",
            "a2": "pending",
        }

    async def test_a_row_parked_as_poison_is_committed_before_any_row_behind_it(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # A decode can fail for a reason that passes, a key service that was down: rolled
        # back, the parked row would be relayed after a row already sent behind it.
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a1", "a2"])
            await pg_client.execute(
                sql.SQL("UPDATE {t} SET payload = %s WHERE payload->>'label' = 'a1'").format(
                    t=sql.Identifier("public", outbox_table)
                ),
                (Jsonb({"label": 7}),),
            )

            with (
                patch(
                    "forze_postgres.adapters.outbox.PostgresOutboxStore.mark_published",
                    side_effect=RuntimeError("connection lost"),
                ),
                suppress(RuntimeError),
            ):
                await _relay(ctx, publish, in_order=True)

            rows = await _rows(pg_client, outbox_table)

        assert sent == []
        assert {label: row["status"] for label, row in rows.items()} == {
            "7": "failed",
            "a2": "pending",
        }

    async def test_an_in_order_pass_refuses_to_run_inside_a_callers_transaction(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # Nested, a pass's parking is not durable until the caller commits, and a second
        # in-order pass in the same transaction already holds the route.
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0"])

            with pytest.raises(CoreException) as caught:
                async with ctx.tx_ctx.scope("default"):
                    await _relay(ctx, publish, in_order=True)

            rows = await _rows(pg_client, outbox_table)

        assert caught.value.code == "outbox_in_order_nested"
        assert sent == []
        assert rows["a0"]["status"] == "pending"

    async def test_a_row_refused_to_the_cap_is_parked_and_the_rows_behind_it_go_in_order(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table)
        sent: list[str] = []

        async def publish(claim: OutboxClaim, payload: Any) -> None:
            if payload.label == "a1":
                raise RuntimeError("message too large")

            sent.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0", "a1", "a2", "a3"])
            results = [await _relay(ctx, publish, in_order=True, max_attempts=3) for _ in range(4)]
            rows = await _rows(pg_client, outbox_table)

        # The pass that parks a1 ends there, so the parking commits before a2 goes out.
        assert [(one.published, one.retried, one.failed) for one in results] == [
            (1, 1, 0),
            (0, 1, 0),
            (0, 0, 1),
            (2, 0, 0),
        ]
        assert sent == ["a0", "a2", "a3"]
        assert {label: (row["status"], row["last_error"]) for label, row in rows.items()} == {
            "a1": ("failed", "message too large")
        }

    async def test_a_retain_store_refuses_an_in_order_pass(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        runtime = _runtime(pg_client, outbox_table, MockState(), storage="retain")

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0"])

            with pytest.raises(CoreException) as caught:
                await OutboxRelay(outbox_spec=_SPEC, in_order=True).to_queue(ctx, _QUEUE)

            rows = await _rows(pg_client, outbox_table)

        assert caught.value.code == "outbox_in_order_unsupported"
        assert rows["a0"]["status"] == "pending"

    @pytest.mark.parametrize("storage", ["retain", "consume"])
    async def test_the_background_step_checks_the_store_at_startup(
        self,
        pg_client: PostgresClient,
        outbox_table: str,
        storage: Literal["retain", "consume"],
    ) -> None:
        state = MockState()
        runtime = _runtime(pg_client, outbox_table, state, storage=storage)
        step = outbox_relay_background_lifecycle_step(
            outbox_spec=_SPEC, queue_spec=_QUEUE, interval=timedelta(hours=1), in_order=True
        )
        startup = step.startup
        assert isinstance(startup, _OutboxRelayBackgroundStartup)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["a0", "a1"])

            if storage == "retain":
                with pytest.raises(CoreException) as caught:
                    await startup(ctx)

                assert caught.value.code == "outbox_in_order_unsupported"
                assert startup.task is None
                return

            await startup(ctx)

            async with asyncio.timeout(10):
                while len(_queued(state)) < 2:
                    await asyncio.sleep(0.02)

            await startup.stop(deadline=float("inf"))

        assert _queued(state) == ["a0", "a1"]


# ....................... #


@pytest.mark.integration
class TestConsumeBackgroundStep:
    async def test_a_failed_pass_ends_the_tick_and_the_next_waits_out_the_backoff(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # Every delete fails, as a missing delivery-log partition would fail it.
        ident = sql.Identifier("public", outbox_table)
        function = sql.Identifier("public", f"{outbox_table}_refuse")
        await pg_client.execute(
            sql.SQL(
                "CREATE FUNCTION {f}() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN RAISE EXCEPTION 'delete refused'; END $$"
            ).format(f=function)
        )
        await pg_client.execute(
            sql.SQL(
                "CREATE TRIGGER refuse BEFORE DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION {f}()"
            ).format(t=ident, f=function)
        )

        state = MockState()
        runtime = _runtime(pg_client, outbox_table, state)
        batch = ["e0", "e1", "e2"]
        loop = asyncio.get_running_loop()
        # When each pass started, and for each failed one the window its backoff was
        # noted in plus the instant it asked to retry at, all on the loop's clock.
        passes: list[float] = []
        noted: list[tuple[float, float, int, float]] = []
        noted_four = asyncio.Event()
        relay_to_queue = OutboxRelay.to_queue
        note_pass = _OutboxRelayBackgroundStartup._note_pass

        async def counting(self: OutboxRelay, *args: Any, **kwargs: Any) -> Any:
            passes.append(loop.time())
            return await relay_to_queue(self, *args, **kwargs)

        def noting(self: _OutboxRelayBackgroundStartup, key: Any, *, failed: bool) -> None:
            before = loop.time()
            note_pass(self, key, failed=failed)
            failures, retry_at = self.backoffs.get(key, (0, 0.0))
            noted.append((before, loop.time(), failures, retry_at))

            if len(noted) == 4:
                noted_four.set()

        step = outbox_relay_background_lifecycle_step(
            outbox_spec=_SPEC,
            queue_spec=_QUEUE,
            interval=timedelta(milliseconds=200),
            jitter=0.0,
            reclaim_stale_after=None,
            limit=len(batch),  # a full batch, so a tolerant tick would claim it again
            max_batches_per_tick=10,
            retry_base_delay=timedelta(milliseconds=10),
            retry_max_backoff=timedelta(milliseconds=800),
        )

        try:
            async with runtime.scope():
                await _stage(runtime.get_context(), batch)

                # Quiet loggers: rendering each failed pass's traceback takes longer than a tick.
                with (
                    patch.object(OutboxRelay, "to_queue", counting),
                    patch.object(_OutboxRelayBackgroundStartup, "_note_pass", noting),
                    patch("forze_kits.integrations.outbox.lifecycle.logger", MagicMock()),
                    patch("forze_postgres.kernel.client.client.logger", MagicMock()),
                ):
                    ctx = runtime.get_context()
                    await step.startup(ctx)

                    try:
                        await asyncio.wait_for(noted_four.wait(), timeout=10)

                    finally:
                        await step.shutdown(ctx)

                rows = await _rows(pg_client, outbox_table)

        finally:
            await pg_client.execute(sql.SQL("DROP FUNCTION {f} CASCADE").format(f=function))

        # Measured against what the step asked for rather than wall-clock ratios: a pass's
        # own length is part of the gap to the next one, and a loaded runner stretches it.
        # One noted failure per pass, so a failed pass ended its tick.
        assert len(passes) == len(noted) == 4
        assert [failures for _, _, failures, _ in noted] == [1, 2, 3, 4]
        # The wait doubles from the interval and stops at retry_max_backoff.
        for (before, after, _, retry_at), wait in zip(noted, (0.2, 0.4, 0.8, 0.8), strict=True):
            assert retry_at - after <= wait + 1e-9 and wait <= retry_at - before + 1e-9
        # No pass ran before the previous one's backoff was waited out.
        assert all(
            started >= retry_at
            for started, (_, _, _, retry_at) in zip(passes[1:], noted, strict=False)
        )
        # Each pass published the batch once, then rolled back: nothing advanced.
        assert len(_queued(state)) == len(batch) * len(passes)
        assert all(row["status"] == "pending" and row["attempts"] == 0 for row in rows.values())


# ....................... #


@pytest.mark.integration
class TestConsumeShutdownDrain:
    async def test_a_drain_shorter_than_the_pass_deadline_still_commits_what_it_published(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        # The pass may publish for a second, and the drain has a second in all: a pass cut
        # at the drain's end would roll back, and every row it published would go again.
        state = MockState()
        runtime = _runtime(pg_client, outbox_table, state, pass_deadline=timedelta(seconds=1))
        step = outbox_relay_background_lifecycle_step(
            outbox_spec=_SPEC,
            queue_spec=_QUEUE,
            reclaim_stale_after=None,
            drain_on_shutdown=True,
            shutdown_drain_timeout=timedelta(seconds=1),
        )
        startup = step.startup
        assert isinstance(startup, _OutboxRelayBackgroundStartup)
        enqueue = MockQueueAdapter.enqueue

        async def slow_enqueue(self: MockQueueAdapter[Any], *args: Any, **kwargs: Any) -> Any:
            await asyncio.sleep(0.3)
            return await enqueue(self, *args, **kwargs)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, [f"e{i}" for i in range(10)])
            # What startup would read from the store, without starting the poll loop.
            startup.scope_ctx = ctx
            startup.passes_roll_back = True

            with (
                patch.object(MockQueueAdapter, "enqueue", slow_enqueue),
                patch("forze_kits.integrations.outbox.lifecycle.logger", MagicMock()),
                patch("forze_postgres.kernel.client.client.logger", MagicMock()),
            ):
                completed = await startup._bounded_drain(
                    ctx, deadline=asyncio.get_running_loop().time() + 10, label="drain"
                )

            rows = await _rows(pg_client, outbox_table)

        published = _queued(state)
        assert published  # the drain did publish
        assert set(published).isdisjoint(rows)  # and everything it published was consumed
        assert completed


# ....................... #


@pytest.mark.integration
class TestConsumeDeliveryLog:
    async def test_a_log_row_commits_and_rolls_back_with_its_delete(
        self, pg_client: PostgresClient, outbox_table: str, make_log: Any
    ) -> None:
        log = await make_log(default_partition=True)
        runtime = _runtime(pg_client, outbox_table, delivery_log=("public", log))
        tenant = uuid4()

        class _PassFailed(Exception):
            pass

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0", "e1", "parked"], tenant_id=tenant)
            store = ctx.outbox.query(_SPEC)

            # Published, then the pass fails before it commits.
            with pytest.raises(_PassFailed):
                async with store.pass_scope():
                    claims = await store.claim_pending()
                    assert await store.mark_published([claim.id for claim in claims]) == 3
                    in_pass = await _logged(pg_client, log)
                    raise _PassFailed

            rolled_back = await _logged(pg_client, log)
            pending = await _rows(pg_client, outbox_table)

            before = utcnow()

            async with store.pass_scope():
                by_label = {claim.payload["label"]: claim for claim in await store.claim_pending()}
                delivered = [by_label["e0"], by_label["e1"]]
                parked = by_label["parked"].id
                assert await store.mark_failed([parked], error="poison") == 1
                # A parked row, an unknown id and an already consumed row are not deleted, so
                # they are not logged.
                marks = [
                    await store.mark_published([*(c.id for c in delivered), parked, uuid4()]),
                    await store.mark_published([delivered[0].id]),
                ]

            after = utcnow()
            logged = await _logged(pg_client, log)
            rows = await _rows(pg_client, outbox_table)

        assert len(in_pass) == 3
        assert rolled_back == []
        assert {row["status"] for row in pending.values()} == {"pending"}
        assert marks == [2, 0]
        assert list(rows) == ["parked"]
        assert sorted(
            (row["id"], row["outbox_route"], row["event_id"], row["tenant_id"]) for row in logged
        ) == sorted((claim.id, _ROUTE, claim.event_id, tenant) for claim in delivered)
        assert all(before <= row["published_at"] <= after for row in logged)

    async def test_a_log_that_cannot_be_resolved_fails_the_pass_before_it_publishes(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        def no_log(tenant_id: UUID | None) -> tuple[str, str]:
            raise LookupError("no delivery log without a tenant")

        runtime = _runtime(pg_client, outbox_table, delivery_log=no_log)
        published: list[str] = []

        async def record(claim: OutboxClaim, payload: Any) -> None:
            published.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0"])

            with pytest.raises(LookupError):
                await _relay(ctx, record)

            rows = await _rows(pg_client, outbox_table)

        # Failing at the mark instead would send the batch on every pass, never to commit.
        assert published == []
        assert (rows["e0"]["status"], rows["e0"]["attempts"]) == ("pending", 0)

    async def test_a_missing_partition_fails_the_pass_and_keeps_its_rows(
        self, pg_client: PostgresClient, outbox_table: str, make_log: Any
    ) -> None:
        # No partition covers today, and there is no default to catch the row.
        log = await make_log(default_partition=False)
        runtime = _runtime(pg_client, outbox_table, delivery_log=("public", log))
        published: list[str] = []

        async def record(claim: OutboxClaim, payload: Any) -> None:
            published.append(payload.label)

        async with runtime.scope():
            ctx = runtime.get_context()
            await _stage(ctx, ["e0", "e1"])

            with (
                patch("forze_postgres.kernel.client.client.logger", MagicMock()),
                pytest.raises(CoreException) as caught,
            ):
                await _relay(ctx, record)

            rows = await _rows(pg_client, outbox_table)
            logged = await _logged(pg_client, log)

        # Postgres reports it as a check violation; the client keeps its message as the cause.
        assert "no partition of relation" in str(caught.value.__cause__)
        assert published == ["e0", "e1"]  # both went out before the pass failed
        assert logged == []
        assert {label: (row["status"], row["attempts"]) for label, row in rows.items()} == {
            "e0": ("pending", 0),
            "e1": ("pending", 0),
        }

    async def test_an_event_staged_again_after_delivery_is_logged_twice(
        self, pg_client: PostgresClient, outbox_table: str, make_log: Any
    ) -> None:
        log = await make_log(default_partition=True)
        runtime = _runtime(pg_client, outbox_table, delivery_log=("public", log))
        event_id = uuid4()

        async with runtime.scope():
            ctx = runtime.get_context()

            # The consumed row no longer dedups the second staging, so it publishes again.
            for _ in range(2):
                await _stage(ctx, ["again"], event_id=event_id)
                assert (await _relay(ctx, _publish_ok)).published == 1

            logged = await _logged(pg_client, log)

        assert [row["event_id"] for row in logged] == [event_id, event_id]
        assert logged[0]["id"] != logged[1]["id"]


# ....................... #


@pytest.mark.integration
class TestConsumeMigration:
    async def test_a_retain_table_drains_and_then_runs_without_the_retain_columns(
        self, pg_client: PostgresClient, outbox_table: str
    ) -> None:
        ident = sql.Identifier("public", outbox_table)
        long_ago = utcnow() - timedelta(hours=1)

        retain = _runtime(pg_client, outbox_table, storage="retain")

        async with retain.scope():
            ctx = retain.get_context()
            await _stage(ctx, ["was-published", "was-processing", "pending"])
            # Leave the shapes a retain deployment leaves behind.
            await pg_client.execute(
                sql.SQL(
                    "UPDATE {t} SET status = 'published', published_at = %s "
                    "WHERE payload->>'label' = 'was-published'"
                ).format(t=ident),
                (long_ago,),
            )
            await pg_client.execute(
                sql.SQL(
                    "UPDATE {t} SET status = 'processing', processing_at = %s "
                    "WHERE payload->>'label' = 'was-processing'"
                ).format(t=ident),
                (long_ago,),
            )

        published: list[str] = []

        async def record(claim: OutboxClaim, payload: Any) -> None:
            published.append(payload.label)

        consume = _runtime(pg_client, outbox_table)

        async with consume.scope():
            ctx = consume.get_context()
            result = await _relay(ctx, record, reclaim_stale_after=timedelta(minutes=5))
            drained = await _rows(pg_client, outbox_table)

        assert result.reclaimed == 1
        assert sorted(published) == ["pending", "was-processing"]
        assert list(drained) == ["was-published"]  # left to the retention job

        # Reclaim off and the published history gone, the two columns can go.
        await pg_client.execute(sql.SQL("DELETE FROM {t}").format(t=ident))
        await pg_client.execute(
            sql.SQL("ALTER TABLE {t} DROP COLUMN processing_at, DROP COLUMN published_at").format(
                t=ident
            )
        )

        async def refuse_poison(claim: OutboxClaim, payload: Any) -> None:
            if payload.label == "flaky":
                raise RuntimeError("broker down")

        async with consume.scope():
            ctx = consume.get_context()
            await _stage(ctx, ["ok", "flaky", "parked"])
            store = ctx.outbox.query(_SPEC)
            await pg_client.execute(
                sql.SQL("UPDATE {t} SET payload = %s WHERE payload->>'label' = 'parked'").format(
                    t=ident
                ),
                (Jsonb({"label": 1}),),
            )
            first = await _relay(ctx, refuse_poison)
            parked = await pg_client.fetch_value(
                sql.SQL("SELECT id FROM {t} WHERE status = 'failed'").format(t=ident)
            )
            requeued = await store.requeue_failed([parked])
            after = await _rows(pg_client, outbox_table)

        assert (first.published, first.retried, first.failed) == (1, 1, 1)
        assert requeued == 1
        assert {label: row["status"] for label, row in after.items()} == {
            "flaky": "pending",
            "1": "pending",
        }
