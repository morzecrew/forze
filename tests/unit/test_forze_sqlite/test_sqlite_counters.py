"""SQLite counters: the shared battery on a frozen clock, sealing, the sweep, and independence
from the documents file's transactions."""

from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from forze.application.contracts.counter import CounterSpec, counter_capabilities
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source
from tests.support.counter_conformance import COUNTER_BATTERY, Check, CounterHarness
from tests.support.sqlite_store import TX, SqliteStoreHarness, sqlite_store

# ----------------------- #

SPEC = CounterSpec(name="lockout")


@pytest.fixture
def clock() -> FrozenTimeSource:
    return FrozenTimeSource(datetime(2026, 1, 1, tzinfo=UTC))


@pytest.fixture
async def store(tmp_path: Path) -> AsyncIterator[SqliteStoreHarness]:
    harness = sqlite_store(tmp_path, counters=["lockout", "other"], documents=["things"])
    yield harness
    await harness.close()


@pytest.fixture
def harness(store: SqliteStoreHarness, clock: FrozenTimeSource) -> CounterHarness:
    run = uuid4().hex[:8]

    async def advance(delta: timedelta) -> None:
        clock.instant += delta

    # Every route is deployment-wide, so there is no second tenant over the same store: the
    # partition check skips visibly.
    return CounterHarness(
        counter=store.ctx.counter(SPEC),
        suffix=lambda name: f"{name}-{run}",
        admin=store.ctx.counter.admin(SPEC),
        wait=advance,
    )


@pytest.mark.conformance(plane="counter", engine="sqlite")
@pytest.mark.parametrize("check", COUNTER_BATTERY, ids=lambda check: check.__name__)
async def test_counter_battery(
    check: Check, harness: CounterHarness, clock: FrozenTimeSource
) -> None:
    with bind_time_source(clock):
        await check(harness)


# ....................... #


async def test_the_port_reports_expiry(store: SqliteStoreHarness) -> None:
    assert counter_capabilities(store.ctx.counter(SPEC)).expiry is True


async def test_an_allocation_survives_the_callers_rollback(store: SqliteStoreHarness) -> None:
    counter = store.ctx.counter(SPEC)

    with pytest.raises(RuntimeError):
        async with store.ctx.tx_ctx.scope(TX):
            assert await counter.incr(suffix="s") == 1
            raise RuntimeError

    assert await counter.incr(suffix="s") == 2


async def test_specs_and_suffixes_are_apart_and_none_is_not_empty(
    store: SqliteStoreHarness,
) -> None:
    lockout, other = store.ctx.counter(SPEC), store.ctx.counter(CounterSpec(name="other"))

    await lockout.incr(by=5)
    await lockout.incr(by=7, suffix="")
    await other.incr(by=11)

    assert await lockout.incr(by=0) == 5
    assert await lockout.incr(by=0, suffix="") == 7
    assert await other.incr(by=0) == 11
    entries = await store.ctx.counter.admin(SPEC).list_counters()
    assert sorted((e.suffix is None, e.value) for e in entries) == [(False, 7), (True, 5)]


async def test_a_suffix_and_value_are_sealed_and_the_expiry_is_not(
    store: SqliteStoreHarness, tmp_path: Path
) -> None:
    await store.ctx.counter(SPEC).incr(by=3, suffix="login-digest-visible", ttl=timedelta(hours=1))
    await store.close()

    raw = (tmp_path / "state.counters.db").read_bytes()
    assert b"login-digest-visible" not in raw

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        ((expires_at,),) = conn.execute("SELECT expires_at FROM counters").fetchall()
    conn.close()

    assert isinstance(expires_at, int)


async def test_a_write_sweeps_lapsed_counters_of_its_spec_only(
    store: SqliteStoreHarness, tmp_path: Path, clock: FrozenTimeSource
) -> None:
    lockout, other = store.ctx.counter(SPEC), store.ctx.counter(CounterSpec(name="other"))

    with bind_time_source(clock):
        for index in range(5):
            await lockout.incr(suffix=f"old-{index}", ttl=timedelta(minutes=1))

        await other.incr(suffix="old", ttl=timedelta(minutes=1))
        clock.instant += timedelta(minutes=2)
        await lockout.incr(suffix="fresh")

    await store.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        rows = conn.execute("SELECT spec, count(*) FROM counters GROUP BY spec").fetchall()
    conn.close()

    assert sorted(rows) == [("lockout", 1), ("other", 1)]


async def test_a_counter_moved_to_another_ref_does_not_open(tmp_path: Path) -> None:
    first = sqlite_store(tmp_path, counters=["lockout"])
    counter = first.ctx.counter(SPEC)
    await counter.incr(by=1, suffix="a")
    await counter.incr(by=9, suffix="b")
    await first.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        conn.execute(
            "UPDATE counters SET blob = (SELECT blob FROM counters ORDER BY ref LIMIT 1) "
            "WHERE ref = (SELECT max(ref) FROM counters)"
        )
    conn.close()
    second = sqlite_store(tmp_path, counters=["lockout"])

    with pytest.raises(CoreException) as moved:
        await second.ctx.counter.admin(SPEC).list_counters()

    assert moved.value.code == "sqlite_row_unreadable"
    await second.close()


async def test_locked_keys_refuse_counter_calls(tmp_path: Path) -> None:
    harness = sqlite_store(tmp_path, counters=["lockout"], master=None)

    for call in (
        lambda: harness.ctx.counter(SPEC).incr(by=0),
        lambda: harness.ctx.counter(SPEC).incr(),
        lambda: harness.ctx.counter.admin(SPEC).list_counters(),
    ):
        with pytest.raises(CoreException) as locked:
            await call()

        assert locked.value.code == "core.crypto.locked"

    await harness.close()
