"""SQLite counters: the shared battery on a frozen clock, sealing, the sweep, and independence
from the documents file's transactions."""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest

from forze.application.contracts.counter import (
    COUNTER_MAX_VALUE,
    COUNTER_MIN_VALUE,
    COUNTER_VALUE_OUT_OF_RANGE_CODE,
    CounterSpec,
    counter_capabilities,
)
from forze.application.contracts.crypto.deps import KeyringDepKey
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_sqlite.adapters.counters import SWEEP_BATCH, SqliteCounter, SqliteCountersFile
from forze_sqlite.kernel.payload import encode_payload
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


async def test_a_purge_deletes_the_lapsed_counters_of_every_spec(
    store: SqliteStoreHarness, tmp_path: Path, clock: FrozenTimeSource
) -> None:
    lockout, other = store.ctx.counter(SPEC), store.ctx.counter(CounterSpec(name="other"))
    admin = cast(SqliteCounter, store.ctx.counter.admin(SPEC))

    with bind_time_source(clock):
        # More than one batch, and a spec that is never written again.
        for index in range(SWEEP_BATCH + 5):
            await lockout.incr(suffix=f"old-{index}", ttl=timedelta(minutes=1))

        await lockout.incr(suffix="forever")
        await other.incr(suffix="old", ttl=timedelta(minutes=1))
        await other.incr(suffix="live", ttl=timedelta(hours=1))
        clock.instant += timedelta(minutes=2)

        assert await admin.purge_expired() == SWEEP_BATCH + 6
        assert await admin.purge_expired() == 0
        assert await other.incr(by=0, suffix="live") == 1

    await store.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        rows = conn.execute("SELECT spec, count(*) FROM counters GROUP BY spec").fetchall()
    conn.close()

    assert sorted(rows) == [("lockout", 1), ("other", 1)]


async def test_a_sub_millisecond_ttl_outlives_the_write_that_sets_it(
    store: SqliteStoreHarness, clock: FrozenTimeSource
) -> None:
    counter, admin = store.ctx.counter(SPEC), store.ctx.counter.admin(SPEC)

    # On an exact millisecond, the deadline is a microsecond on, inside that millisecond.
    with bind_time_source(clock):
        assert await counter.incr(suffix="s", ttl=timedelta(microseconds=1)) == 1
        assert await counter.incr(by=0, suffix="s") == 1
        assert [e.value for e in await admin.list_counters()] == [1]

        clock.instant += timedelta(milliseconds=1)
        assert await counter.incr(by=0, suffix="s") == 0


async def test_a_counter_lapsing_while_the_listing_waits_for_the_file_is_not_listed(
    store: SqliteStoreHarness, clock: FrozenTimeSource
) -> None:
    counter, admin = store.ctx.counter(SPEC), store.ctx.counter.admin(SPEC)
    file = _counters_file(store)
    held, release = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        async with file.transaction():
            held.set()
            await release.wait()

    with bind_time_source(clock):
        await counter.incr(suffix="brief", ttl=timedelta(seconds=1))
        await counter.incr(suffix="kept")
        holder = asyncio.create_task(hold())
        await held.wait()
        listing = asyncio.create_task(admin.list_counters())
        await asyncio.sleep(0.05)
        assert not listing.done(), "the listing waits for the file"

        clock.instant += timedelta(seconds=1)
        release.set()
        await holder

        assert [e.suffix for e in await listing] == ["kept"]


@pytest.mark.parametrize(
    "step",
    [
        lambda counter: counter.incr(by=COUNTER_MAX_VALUE + 1, suffix="s"),
        lambda counter: counter.incr_batch(size=COUNTER_MAX_VALUE + 1, suffix="s"),
        lambda counter: counter.decr(by=COUNTER_MIN_VALUE, suffix="s"),
    ],
    ids=["incr", "incr_batch", "decr"],
)
async def test_a_step_outside_the_range_is_refused_even_when_the_sum_is_inside(
    store: SqliteStoreHarness, step: Any
) -> None:
    counter = store.ctx.counter(SPEC)
    await counter.reset(-1, suffix="s")

    # -1 plus the step is the largest value, so only checking the step itself refuses it.
    with pytest.raises(CoreException) as refused:
        await step(counter)

    assert refused.value.code == COUNTER_VALUE_OUT_OF_RANGE_CODE
    assert await counter.incr(by=0, suffix="s") == -1


@pytest.mark.parametrize(
    "write",
    [
        lambda counter: counter.reset(True, suffix="s"),
        lambda counter: counter.incr(by=True, suffix="new"),
        lambda counter: counter.incr_batch(size=True, suffix="new"),
    ],
    ids=["reset", "incr", "incr_batch"],
)
async def test_a_boolean_is_never_stored_as_a_counter_value(
    store: SqliteStoreHarness, write: Any
) -> None:
    counter = store.ctx.counter(SPEC)
    await counter.reset(5, suffix="s")

    with pytest.raises(CoreException) as refused:
        await write(counter)

    assert refused.value.kind is ExceptionKind.PRECONDITION
    entries = await store.ctx.counter.admin(SPEC).list_counters()
    assert [(e.suffix, e.value, type(e.value)) for e in entries] == [("s", 5, int)]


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
        lambda: cast(SqliteCounter, harness.ctx.counter.admin(SPEC)).purge_expired(),
    ):
        with pytest.raises(CoreException) as locked:
            await call()

        assert locked.value.code == "core.crypto.locked"

    await harness.close()


def _counters_file(store: SqliteStoreHarness) -> SqliteCountersFile:
    client = store.client

    return client.store(
        "state.counters", SqliteCountersFile, lambda path: SqliteCountersFile(client=client, path=path)
    )


@pytest.mark.parametrize(
    ("damage", "reason"),
    [
        ("text", "a cell is not a blob"),
        (b"{not json", "its payload is malformed"),
        (encode_payload({"suffix": "a"}), "its payload is malformed"),
        (encode_payload({"suffix": "a", "value": "1"}), "its payload is malformed"),
        (encode_payload({"suffix": 7, "value": 1}), "its payload is malformed"),
        (encode_payload({"suffix": "a", "value": True}), "its payload is malformed"),
    ],
    ids=["a text cell", "not json", "no value", "a text value", "a number suffix", "a boolean value"],
)
async def test_a_counter_that_does_not_open_fails_the_call_and_names_why(
    tmp_path: Path, damage: str | bytes, reason: str
) -> None:
    first = sqlite_store(tmp_path, counters=["lockout"])
    await first.ctx.counter(SPEC).incr(by=1, suffix="a")

    file = _counters_file(first)
    (ref,) = await file.fetch(lambda conn: conn.execute("SELECT ref FROM counters").fetchone())
    # Sealed under the right key and place, so only the payload itself is wrong.
    blob = damage

    if isinstance(damage, bytes):
        aad = file.aad("counter", SPEC.name, ref.hex())
        blob = await first.ctx.deps.provide(KeyringDepKey).encrypt(damage, tenant=None, aad=aad)

    await first.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        conn.execute("UPDATE counters SET blob = ?", (blob,))
    conn.close()
    second = sqlite_store(tmp_path, counters=["lockout"])

    with pytest.raises(CoreException) as unreadable:
        await second.ctx.counter.admin(SPEC).list_counters()

    assert unreadable.value.code == "sqlite_row_unreadable"
    assert unreadable.value.kind is ExceptionKind.INTERNAL
    assert unreadable.value.details["reason"] == reason
    await second.close()


async def test_a_key_service_failure_opening_a_counter_is_not_called_damage(
    store: SqliteStoreHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await store.ctx.counter(SPEC).incr(by=1, suffix="a")
    cipher = store.ctx.deps.provide(KeyringDepKey)

    async def unreachable(*args: object, **kwargs: object) -> bytes:
        raise exc.infrastructure("the key service is unreachable", code="kms_unreachable")

    monkeypatch.setattr(type(cipher), "decrypt", unreachable)

    with pytest.raises(CoreException) as failed:
        await store.ctx.counter.admin(SPEC).list_counters()

    assert failed.value.code == "kms_unreachable"
