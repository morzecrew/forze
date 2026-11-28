"""Lifetime leadership on the Postgres lock: one leader, and a takeover after a kill.

What a deployment without Redis elects its relay or scheduler leader with. Real time, so the
lease is short and the bounds carry slack for scheduling. Each replica is its own step,
context and adapter over one lease table.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any
from uuid import uuid4

import attrs
import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from forze.application.contracts.dlock import DistributedLockSpec
from forze.application.execution.context.drainable import Drainables
from forze.base.primitives import monotonic
from forze_kits.lifecycle import LeadershipSpec, Term, leadership_lifecycle_step
from forze_postgres.adapters.dlock import PostgresDistributedLockAdapter
from forze_postgres.adapters.store_schema import dlock_shape
from forze_postgres.execution.deps.configs import PostgresDistributedLockConfig
from forze_postgres.kernel.client import PostgresClient
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

TTL, RENEW, CAMPAIGN, MARGIN = 1.5, 0.3, 0.2, 0.1
SLACK = 0.5

SPEC = LeadershipSpec(
    lock=DistributedLockSpec(
        name="it-leader", ttl=timedelta(seconds=TTL), requires_fencing_token=True
    ),
    key="relay",
    renew_every=timedelta(seconds=RENEW),
    campaign_every=timedelta(seconds=CAMPAIGN),
    margin=timedelta(seconds=MARGIN),
    yield_grace=timedelta(seconds=0.3),
    release_timeout=timedelta(seconds=0.3),
)


@attrs.define(slots=True, eq=False)
class _Dlock:
    lock: PostgresDistributedLockAdapter

    def command(self, _spec: DistributedLockSpec) -> PostgresDistributedLockAdapter:
        return self.lock

    def query(self, _spec: DistributedLockSpec) -> PostgresDistributedLockAdapter:
        return self.lock


@attrs.define(slots=True, eq=False)
class _Ctx:
    dlock: _Dlock
    drainables: Drainables = attrs.field(factory=Drainables)


@attrs.define(slots=True, eq=False)
class _Fleet:
    client: PostgresClient
    table: str
    terms: list[tuple[str, Term]] = attrs.field(factory=list)
    replicas: list[tuple[Any, _Ctx]] = attrs.field(factory=list)

    async def start(self, name: str) -> Any:
        async def lead(_ctx: Any, term: Term) -> None:
            self.terms.append((name, term))
            await term.ended.wait()

        lock = PostgresDistributedLockAdapter(
            client=self.client,
            config=PostgresDistributedLockConfig(relation=("public", self.table)),
            spec=SPEC.lock,
        )
        step = leadership_lifecycle_step(SPEC, owner=name, lead=lead)
        ctx = _Ctx(dlock=_Dlock(lock=lock))
        await step.startup(ctx)  # type: ignore[arg-type]
        self.replicas.append((step, ctx))

        return step

    async def stop_all(self) -> None:
        await asyncio.gather(*(ctx.drainables.stop_all(grace=5) for _, ctx in self.replicas))


async def _wait_for(predicate: Any, *, within: float) -> None:
    deadline = monotonic() + within

    while not predicate():
        if monotonic() >= deadline:
            raise AssertionError(f"not reached within {within}s")

        await asyncio.sleep(0.02)


@pytest_asyncio.fixture
async def fleet(pg_client: PostgresClient) -> _Fleet:
    table = f"leader_{uuid4().hex[:8]}"
    shape = dlock_shape(PostgresDistributedLockConfig(relation=UNUSED_RELATION))
    await create_owned_table(pg_client, shape, "public", table)

    return _Fleet(client=pg_client, table=table)


# ....................... #


async def test_one_leader_among_three(fleet: _Fleet) -> None:
    try:
        for name in ("a", "b", "c"):
            await fleet.start(name)

        await asyncio.sleep(3 * TTL)  # many renewals

        assert len(fleet.terms) == 1
        assert fleet.terms[0][1].live()
        assert fleet.terms[0][1].token is not None

    finally:
        await fleet.stop_all()


async def test_takeover_after_a_kill_within_ttl_plus_a_campaign_interval(
    fleet: _Fleet,
) -> None:
    try:
        first = await fleet.start("a")
        await _wait_for(lambda: len(fleet.terms) == 1, within=1)
        await fleet.start("b")
        await asyncio.sleep(1)

        killed_at = monotonic()
        first.startup.control.task.cancel()  # the process dies; nothing is released
        await _wait_for(lambda: len(fleet.terms) == 2, within=TTL + CAMPAIGN + SLACK)

        (_, old), (replica, new) = fleet.terms
        assert replica == "b"
        assert monotonic() - killed_at <= TTL + CAMPAIGN + SLACK
        assert new.token is not None and old.token is not None
        assert new.token > old.token

    finally:
        await fleet.stop_all()
