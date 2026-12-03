"""Conformance battery for the series plane: the mock and the SQLite store.

Every adapter stores rows and nothing else, and one engine does the rest, so what this
battery proves is that each adapter's rows behave the way the engine relies on: an insert
that refuses a taken ``(tier, at)``, a range that is half-open and ordered, bounds, deletes
below a time, and a quarantine that takes the row out.

The claims, in the order a reader should meet them:

1. **a round reads back** as step summaries, from raw rows and from a rollup;
2. **the same values give the same buckets** whether the hour is rolled up or still raw;
3. **a second holds one round**, and a round in a rolled-up bucket is refused;
4. **compaction is bounded** by ``catch_up`` and finishes over the following calls;
5. **retention** drops raw rows only once rolled up, and the coarsest tier by its own keep;
6. **a selector** leaves keys out and merges the keys it maps to one name;
7. **a read refuses** unaligned bounds, too many steps, and a step no tier serves;
8. **a bad round is refused** before anything is stored;
9. **sealed rows are bound to their place**: a row copied to another second does not open,
   a read raises ``row_unreadable``, compaction moves it aside, and appends go on;
10. **locked keys refuse every call**, on an empty store too, and a store sealed under keys
    that are gone is set aside and started anew;
11. **``reencrypt``** re-seals every row and moves a damaged coarsest-tier row aside;
12. **a store keeps its shape**: a spec with other steps or another accuracy is refused;
13. **a coarser tier waits for the finer one**: a backlog never rolls a day from half its hours;
14. **a lost row is reported**: a quarantined row's step says how many rows went aside, up
    the tiers, even when the whole hour was lost;
15. **a future-stamped round cannot advance retention**: the process clock caps it;
16. **a gap longer than raw_keep refuses nothing**: once the raw rows from before it are gone,
    a fine step over the rounds since is answered from them;
17. **raw rows are cut at an hour**: a fine step from the hour the cut falls in is answered
    whole, never with that hour's rolled-up rounds left out.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, final

import attrs
import pytest

from forze.application.contracts.series import (
    RAW_TIER,
    SERIES_POINT_EXISTS_CODE,
    SERIES_POINT_LATE_CODE,
    SERIES_POINTS_INVALID_CODE,
    SERIES_RANGE_INVALID_CODE,
    SERIES_ROW_UNREADABLE_CODE,
    SERIES_SHAPE_CHANGED_CODE,
    SERIES_STEP_UNSERVED_CODE,
    SeriesSpec,
    SeriesTier,
)
from forze.application.integrations.series import CANARY_TIER, SeriesEngine, SeriesRowStore
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_kms.local import LockableKeyManagement

# ----------------------- #

T0 = datetime(2026, 11, 1, tzinfo=UTC)
"""Midnight, so every hour and day boundary below is a whole number of steps from it."""

CLOCK = T0 + timedelta(days=365)
"""The process clock the battery runs on: after every round it appends, whatever the wall
clock says, since an append compacts with the earlier of its round's time and the clock."""

HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)
MASTER = {"k1": bytes(range(32))}
OTHER_MASTER = {"k1": bytes(range(1, 33))}

# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class SeriesHarness:
    """One adapter under test."""

    engine: Callable[[SeriesSpec], SeriesEngine]
    """The ports of a spec, built through the leg's deps the way ``ctx.series`` builds them."""

    rows: Callable[[SeriesSpec], SeriesRowStore]
    """The spec's rows, for the checks that tamper with them."""

    name: Callable[[str], str]
    """A spec name unique to this run, and a safe file name."""

    kms: LockableKeyManagement | None = None
    """The key backend of a sealing leg, unlocked with :data:`MASTER`; ``None`` when unsealed."""

    # ....................... #

    def spec(self, label: str, **overrides: Any) -> SeriesSpec:
        params: dict[str, Any] = {"encryption": "at_rest" if self.kms is not None else "none"}

        return SeriesSpec(name=self.name(label), **(params | overrides))


Check = Callable[[SeriesHarness], Awaitable[None]]

# ....................... #


async def _minutes(
    series: SeriesEngine,
    start: datetime,
    count: int,
    value: Callable[[int], dict[str, float]],
) -> None:
    for i in range(count):
        await series.append(start + i * MINUTE, value(i))


async def _refused(call: Awaitable[Any]) -> CoreException:
    with pytest.raises(CoreException) as refused:
        await call

    return refused.value


def _all(key: str) -> str:
    return key


_FAR = int((T0 + timedelta(days=3650)).timestamp())


# ....................... #


async def check_a_round_reads_back_as_step_summaries(h: SeriesHarness) -> None:
    """Three hours of minute rounds: hourly buckets from the rollup and the open hour."""

    series = h.engine(h.spec("readback"))
    await _minutes(series, T0, 180, lambda i: {"lat": float(i % 60 + 1)})

    hourly = await series.range(_all, T0, T0 + 3 * HOUR, HOUR)

    assert [b.at for b in hourly["lat"]] == [T0, T0 + HOUR, T0 + 2 * HOUR]
    for bucket in hourly["lat"]:
        assert (bucket.n, bucket.mean, bucket.max) == (60, 30.5, 60.0)
        assert bucket.quantiles[0.5] == pytest.approx(30.5, rel=0.08)
        assert bucket.quantiles[0.9] == pytest.approx(54.0, rel=0.08)
        assert bucket.quantiles[0.9] <= bucket.max

    minutes = await series.range(_all, T0 + 2 * HOUR, T0 + 2 * HOUR + 5 * MINUTE, MINUTE)
    assert [b.n for b in minutes["lat"]] == [1] * 5
    assert [b.max for b in minutes["lat"]] == [1.0, 2.0, 3.0, 4.0, 5.0]


async def check_rolled_and_raw_hours_give_the_same_buckets(h: SeriesHarness) -> None:
    """The first two hours are rolled up after a third arrives; the reads agree."""

    series = h.engine(h.spec("parity"))

    for i in reversed(range(120)):  # newest first, so no append rolls anything
        await series.append(T0 + i * MINUTE, {"v": float(i * 7 % 97)})

    before = await series.range(_all, T0, T0 + 2 * HOUR, HOUR)
    assert (await h.rows(series.spec).bounds(3600)) is None, "read from raw rows"
    await series.compact(T0 + 2 * HOUR)
    after = await series.range(_all, T0, T0 + 2 * HOUR, HOUR)

    assert (await h.rows(series.spec).bounds(3600)) is not None, "the hours rolled up"
    for raw, rolled in zip(before["v"], after["v"], strict=True):
        assert (raw.at, raw.n, raw.max) == (rolled.at, rolled.n, rolled.max)
        assert raw.mean == pytest.approx(rolled.mean)
        assert raw.quantiles == rolled.quantiles


async def check_a_second_holds_one_round(h: SeriesHarness) -> None:
    series = h.engine(h.spec("once"))
    await series.append(T0, {"a": 1.0})

    taken = await _refused(series.append(T0 + timedelta(milliseconds=400), {"a": 2.0}))
    assert taken.code == SERIES_POINT_EXISTS_CODE

    # The next hour's first round rolls the first hour up; a round back in it is late.
    await series.append(T0 + HOUR, {"a": 3.0})
    late = await _refused(series.append(T0 + 30 * MINUTE, {"a": 4.0}))
    assert late.code == SERIES_POINT_LATE_CODE

    hourly = await series.range(_all, T0, T0 + 2 * HOUR, HOUR)
    assert [b.n for b in hourly["a"]] == [1, 1]


async def check_compaction_is_bounded_and_catches_up(h: SeriesHarness) -> None:
    series = h.engine(h.spec("catchup", catch_up=2))
    rows = h.rows(series.spec)

    # Newest first: an append compacts up to its own time, so none of these rolls anything.
    for hour in reversed(range(5)):
        await series.append(T0 + hour * HOUR + 10 * MINUTE, {"a": float(hour)})

    assert await rows.bounds(3600) is None

    rolled = [(await series.compact(T0 + 10 * HOUR)).rolled[3600] for _ in range(4)]

    assert rolled == [2, 2, 1, 0], "two hours a call, until all five are rolled"
    hourly = await series.range(_all, T0, T0 + 5 * HOUR, HOUR)
    assert [b.max for b in hourly["a"]] == [0.0, 1.0, 2.0, 3.0, 4.0]


async def check_retention_never_drops_what_is_not_rolled_up(h: SeriesHarness) -> None:
    spec = h.spec(
        "retention",
        raw_keep=timedelta(hours=2),
        rollups=(SeriesTier(step=HOUR, keep=timedelta(hours=6)),),
        catch_up=1,
    )
    series = h.engine(spec)
    rows = h.rows(spec)

    for hour in reversed(range(4)):  # newest first, so no append rolls anything
        await series.append(T0 + hour * HOUR, {"a": float(hour)})

    # A compaction far ahead rolls one hour (catch_up=1) and drops only raw rows it covers.
    report = await series.compact(T0 + timedelta(days=2))
    assert report.rolled[3600] == 1
    remaining = await rows.rows(RAW_TIER, 0, 2**62)
    assert len(remaining) >= 2, "raw rows not yet rolled up are kept past raw_keep"

    for _ in range(5):
        await series.compact(T0 + timedelta(days=2))

    # Everything rolled; the coarsest tier then drops by its own keep, with no tier after it.
    assert await rows.bounds(RAW_TIER) is None
    assert await rows.bounds(3600) is None


async def check_a_selector_drops_and_merges_keys(h: SeriesHarness) -> None:
    series = h.engine(h.spec("select"))
    await series.append(T0, {"db.a": 10.0, "db.b": 30.0, "cpu": 99.0})
    await series.append(T0 + MINUTE, {"db.a": 20.0, "db.b": 40.0, "cpu": 98.0})

    def group(key: str) -> str | None:
        return "db" if key.startswith("db.") else None

    out = await series.range(group, T0, T0 + HOUR, HOUR)

    assert list(out) == ["db"]
    (bucket,) = out["db"]
    assert (bucket.n, bucket.mean, bucket.max) == (4, 25.0, 40.0)


async def check_a_read_refuses_what_it_cannot_answer_whole(h: SeriesHarness) -> None:
    spec = h.spec("bounds", max_steps=100)
    series = h.engine(spec)
    await series.append(T0, {"a": 1.0})

    unaligned = await _refused(series.range(_all, T0 + 30 * MINUTE, T0 + 2 * HOUR, HOUR))
    assert unaligned.code == SERIES_RANGE_INVALID_CODE

    fractional = await _refused(series.range(_all, T0, T0 + HOUR, timedelta(milliseconds=1500)))
    assert fractional.code == SERIES_RANGE_INVALID_CODE

    too_many = await _refused(series.range(_all, T0, T0 + 101 * MINUTE, MINUTE))
    assert too_many.code == SERIES_RANGE_INVALID_CODE

    naive = await _refused(series.range(_all, T0.replace(tzinfo=None), T0 + HOUR, HOUR))
    assert naive.code == SERIES_RANGE_INVALID_CODE

    assert await series.range(_all, T0 + HOUR, T0 + 2 * HOUR, HOUR) == {}, "no zero buckets"

    # Only the hourly tier holds the oldest data once raw rows age out; a 90-minute step
    # is not a multiple of it, so the read is refused rather than answered in part.
    short = h.spec(
        "unserved",
        raw_keep=timedelta(hours=2),
        rollups=(SeriesTier(step=HOUR, keep=timedelta(days=2)),),
    )
    series = h.engine(short)
    for hour in range(6):
        await series.append(T0 + hour * HOUR, {"a": float(hour)})
    await series.compact(T0 + 6 * HOUR)

    step = timedelta(minutes=90)
    unserved = await _refused(series.range(_all, T0, T0 + 6 * step, step))
    assert unserved.code == SERIES_STEP_UNSERVED_CODE
    assert await series.range(_all, T0 - 16 * step, T0 - 8 * step, step) == {}, (
        "a range before every row touches no tier, so nothing refuses it"
    )

    served = await series.range(_all, T0, T0 + 6 * HOUR, 2 * HOUR)
    assert sum(b.n for b in served["a"]) == 6

    for hour in range(4):  # hours raw no longer holds, moved aside: still not answered in part
        assert await h.rows(short).quarantine(3600, int((T0 + hour * HOUR).timestamp()), "x")
    lost = await _refused(series.range(_all, T0, T0 + 6 * step, step))
    assert lost.code == SERIES_STEP_UNSERVED_CODE

    # An hourly bucket starting before the range still covers its start: refused, not empty.
    straddle = h.engine(h.spec("straddle", raw_keep=timedelta(hours=2), rollups=short.rollups))
    for hour in range(4):
        await straddle.append(T0 + hour * HOUR + 45 * MINUTE, {"a": 1.0})
    await straddle.append(T0 + 6 * HOUR, {"a": 1.0})  # rolls 03:00 and drops its raw round

    half = timedelta(minutes=30)
    covered = await _refused(straddle.range(_all, T0 + 3 * HOUR + half, T0 + 4 * HOUR, half))
    assert covered.code == SERIES_STEP_UNSERVED_CODE


async def check_a_gap_longer_than_raw_keep_refuses_nothing(h: SeriesHarness) -> None:
    spec = h.spec(
        "gap",
        raw_keep=timedelta(hours=6),
        rollups=(SeriesTier(step=HOUR, keep=timedelta(days=2)),),
    )
    series = h.engine(spec)
    await _minutes(series, T0, 120, lambda _: {"a": 1.0})

    # Off for a day; back at half past, so the first hour after the gap rolls up from half of
    # it. Raw rows from before the gap are gone by then, and their hours remain.
    back = T0 + timedelta(days=1, minutes=30)
    await _minutes(series, back, 240, lambda _: {"a": 1.0})
    assert (await h.rows(spec).bounds(RAW_TIER) or (0, 0))[0] > int(T0.timestamp() + 2 * 3600)

    day = T0 + timedelta(days=1)
    step = timedelta(minutes=5)
    read = await series.range(_all, day, day + 4 * HOUR, step)
    assert sum(b.n for b in read["a"]) == 210, "every round since the gap, from raw rows"


async def check_raw_rows_are_cut_at_an_hour(h: SeriesHarness) -> None:
    spec = h.spec(
        "cut",
        raw_keep=timedelta(hours=2),
        rollups=(SeriesTier(step=HOUR, keep=timedelta(days=2)),),
    )
    series = h.engine(spec)
    # A round every ten minutes until 04:50: raw_keep then reaches back to 02:50.
    for i in range(30):
        await series.append(T0 + i * 10 * MINUTE, {"a": 1.0})

    step = timedelta(minutes=5)
    read = await series.range(_all, T0 + 2 * HOUR, T0 + 3 * HOUR, step)
    assert sum(b.n for b in read["a"]) == 6, "02:00 to 02:50, none left out"


async def check_a_bad_round_is_refused_before_it_is_stored(h: SeriesHarness) -> None:
    series = h.engine(h.spec("badround"))

    for points in (
        {},
        {"a": 10**400},
        {"a": -1.0},
        {"a": float("nan")},
        {"a": float("inf")},
        {"a": True},
        {"": 1.0},
        {"k" * 257: 1.0},
        {f"k{i}": 1.0 for i in range(10_001)},
    ):
        refused = await _refused(series.append(T0, points))  # type: ignore[arg-type]
        assert refused.code == SERIES_POINTS_INVALID_CODE

    naive = await _refused(series.append(T0.replace(tzinfo=None), {"a": 1.0}))
    assert naive.code == SERIES_POINTS_INVALID_CODE

    assert await h.rows(series.spec).bounds(RAW_TIER) is None


async def check_a_moved_sealed_row_does_not_open(h: SeriesHarness) -> None:
    if h.kms is None:
        pytest.skip("an unsealed row is not bound to its place")

    series = h.engine(h.spec("moved"))
    rows = h.rows(series.spec)
    await series.append(T0, {"a": 1.0})

    blob = await rows.get(RAW_TIER, int(T0.timestamp()))
    assert blob is not None
    moved_to = int((T0 + MINUTE).timestamp())
    await rows.insert(RAW_TIER, moved_to, blob)

    unreadable = await _refused(series.range(_all, T0, T0 + HOUR, HOUR))
    assert unreadable.code == SERIES_ROW_UNREADABLE_CODE
    assert unreadable.details is not None and unreadable.details["at"] == moved_to

    # Rolling the hour up moves the row aside; the store then takes rounds and reads again.
    report = await series.compact(T0 + HOUR)
    assert report.quarantined == {RAW_TIER: 1}
    assert report.rolled[3600] == 1
    assert await rows.get(RAW_TIER, moved_to) is None
    await series.append(T0 + HOUR, {"a": 2.0})

    (rolled,) = (await series.range(_all, T0, T0 + HOUR, HOUR))["a"]
    assert (rolled.n, rolled.missing) == (1, 1), "the hour says a row went aside"

    hourly = await series.range(_all, T0, T0 + 2 * HOUR, HOUR)
    assert [b.n for b in hourly["a"]] == [1, 1]


async def check_locked_keys_refuse_every_call(h: SeriesHarness) -> None:
    if h.kms is None:
        pytest.skip("an unsealed series has no keys to lock")

    kms = h.kms
    empty = h.engine(h.spec("locked-empty"))
    used = h.engine(h.spec("locked-used"))
    await used.append(T0, {"a": 1.0})

    kms.lock()

    try:
        for series in (empty, used):
            for call in (
                series.append(T0 + MINUTE, {"a": 1.0}),
                series.range(_all, T0, T0 + HOUR, HOUR),
                series.compact(T0 + HOUR),
                series.reencrypt(),
            ):
                refused = await _refused(call)
                assert refused.code == "core.crypto.locked"

        # Unlocked with keys that are not the ones it was sealed under: set aside, anew.
        kms.unlock(dict(OTHER_MASTER))
        await used.append(T0 + 2 * MINUTE, {"a": 5.0})
        out = await used.range(_all, T0, T0 + HOUR, HOUR)
        assert [(b.n, b.max) for b in out["a"]] == [(1, 5.0)]

    finally:
        kms.unlock(dict(MASTER))


async def check_reencrypt_reseals_every_row(h: SeriesHarness) -> None:
    spec = h.spec("reencrypt")
    series = h.engine(spec)
    rows = h.rows(spec)
    await _minutes(series, T0, 61, lambda i: {"a": float(i)})

    async def stored() -> dict[tuple[int, int], bytes]:
        return {
            (tier, at): blob for tier in (RAW_TIER, 3600) for at, blob in await rows.rows(tier, 0, 2**62)
        }

    before = await stored()
    report = await series.reencrypt(chunk_size=7)

    if h.kms is None:
        assert (report.rewritten, report.quarantined) == (0, 0)
        return

    assert report.rewritten == len(before) + 1, "every row and the canary"
    after = await stored()
    assert set(after) == set(before)
    assert all(after[key] != before[key] for key in before), "fresh envelopes"
    assert (await series.range(_all, T0, T0 + 2 * HOUR, HOUR))["a"][0].n == 60

    # A damaged coarsest-tier row is never opened by compaction: reencrypt moves it aside.
    hour = int(T0.timestamp())
    await rows.replace(3600, hour, b"damaged")
    unreadable = await _refused(series.range(_all, T0, T0 + HOUR, HOUR))
    assert unreadable.code == SERIES_ROW_UNREADABLE_CODE
    assert "reencrypt" in unreadable.summary

    report = await series.reencrypt()
    assert report.quarantined == 1
    assert await rows.get(3600, hour) is None


async def check_a_store_keeps_its_shape(h: SeriesHarness) -> None:
    label = "shape"
    series = h.engine(h.spec(label))
    await series.append(T0, {"a": 1.0})

    for overrides in (
        {"relative_accuracy": 0.02},
        {"rollups": (SeriesTier(step=2 * HOUR, keep=timedelta(days=90)),)},
    ):
        other = h.engine(h.spec(label, **overrides))
        changed = await _refused(other.range(_all, T0, T0 + 2 * HOUR, 2 * HOUR))
        assert changed.code == SERIES_SHAPE_CHANGED_CODE

    if h.kms is not None:
        unsealed = await _refused(h.engine(h.spec(label, encryption="none")).range(_all, T0, T0 + HOUR, HOUR))
        assert unsealed.code == SERIES_SHAPE_CHANGED_CODE, "a sealed store read unsealed is not damaged"

    # The rows are untouched, and the store's own spec still reads them.
    same = h.engine(h.spec(label, raw_keep=timedelta(days=30)))
    assert (await same.range(_all, T0, T0 + HOUR, HOUR))["a"][0].n == 1


async def check_a_coarser_tier_waits_for_the_finer_one(h: SeriesHarness) -> None:
    spec = h.spec(
        "tiers",
        rollups=(
            SeriesTier(step=HOUR, keep=timedelta(days=30)),
            SeriesTier(step=timedelta(days=1), keep=timedelta(days=365)),
        ),
        catch_up=6,
    )
    series = h.engine(spec)
    rows = h.rows(spec)

    for hour in reversed(range(48)):  # newest first, so no append rolls anything
        await series.append(T0 + hour * HOUR, {"a": 1.0})

    later = T0 + timedelta(days=3)
    await series.compact(later)
    assert await rows.bounds(86400) is None, "six hours rolled; no day is ready"

    for _ in range(8):
        await series.compact(later)

    daily = await series.range(_all, T0, T0 + timedelta(days=2), timedelta(days=1))
    assert [b.n for b in daily["a"]] == [24, 24]
    assert (await rows.bounds(86400)) == (int(T0.timestamp()), int(T0.timestamp()) + 86400)


async def check_a_lost_row_is_reported_not_hidden(h: SeriesHarness) -> None:
    spec = h.spec(
        "lost",
        rollups=(
            SeriesTier(step=HOUR, keep=timedelta(days=30)),
            SeriesTier(step=timedelta(days=1), keep=timedelta(days=365)),
        ),
    )
    series = h.engine(spec)
    rows = h.rows(spec)

    # The whole first hour is unreadable; the second holds one good round.
    await series.compact(T0)  # the store is probed before its rows are damaged
    await rows.insert(RAW_TIER, int(T0.timestamp()), b"damaged")
    await rows.insert(RAW_TIER, int((T0 + MINUTE).timestamp()), b"damaged")

    report = await series.compact(T0 + HOUR)
    assert report.quarantined == {RAW_TIER: 2}
    assert report.rolled[3600] == 1, "a keyless row carries the loss"

    await series.append(T0 + HOUR, {"a": 5.0})
    await series.append(T0 + timedelta(days=1, hours=1), {"a": 6.0})  # the next day's hours
    await series.compact(T0 + timedelta(days=3))

    # Up the tiers, the day carries both losses next to the one round that survived.
    (day,) = (await series.range(_all, T0, T0 + timedelta(days=1), timedelta(days=1)))["a"]
    assert (day.n, day.max, day.missing) == (1, 5.0, 2)

    # Read hourly, the lost hour is a gap, not a zero.
    hourly = await series.range(_all, T0, T0 + 2 * HOUR, HOUR)
    assert [(b.at, b.missing) for b in hourly["a"]] == [(T0 + HOUR, 0)]


async def check_a_future_round_cannot_advance_retention(h: SeriesHarness) -> None:
    spec = h.spec("future")
    series = h.engine(spec)
    rows = h.rows(spec)

    with bind_time_source(FrozenTimeSource(T0 + 3 * HOUR)):
        for hour in range(3):
            await series.append(T0 + hour * HOUR, {"a": float(hour)})

        await series.append(T0 + timedelta(days=3650), {"a": 9.0})

    assert await rows.bounds(3600) is not None, "the hours are still there"
    assert len(await rows.rows(RAW_TIER, 0, 2**62)) == 4


async def check_a_row_already_quarantined_counts_once(h: SeriesHarness) -> None:
    series = h.engine(h.spec("counted"))
    rows = h.rows(series.spec)
    await series.append(T0, {"a": 1.0})
    await rows.insert(RAW_TIER, int((T0 + MINUTE).timestamp()), b"damaged")
    await rows.quarantine(RAW_TIER, int((T0 + MINUTE).timestamp()), "core.series.row_unreadable")

    (raw,) = (await series.range(_all, T0, T0 + HOUR, HOUR))["a"]
    assert (raw.n, raw.missing) == (1, 1), "read from raw rows, the quarantined one counts"

    await series.compact(T0 + HOUR)
    (rolled,) = (await series.range(_all, T0, T0 + HOUR, HOUR))["a"]
    assert (rolled.n, rolled.missing) == (1, 1), "read from the rollup, it counts once"


async def check_a_damaged_canary_sets_the_store_aside(h: SeriesHarness) -> None:
    if h.kms is None:
        pytest.skip("an unsealed canary has no envelope to damage")

    series = h.engine(h.spec("canary"))
    rows = h.rows(series.spec)
    await series.append(T0, {"a": 1.0})
    await rows.replace(-1, 0, b"not an envelope, not a canary")

    h.kms.lock()
    h.kms.unlock(dict(MASTER))  # the next call probes again

    await series.append(T0 + MINUTE, {"a": 2.0})
    out = await series.range(_all, T0, T0 + HOUR, HOUR)
    assert [(b.n, b.max) for b in out["a"]] == [(1, 2.0)], "set aside and started anew"


async def check_the_rows_answer_absent_rows(h: SeriesHarness) -> None:
    rows = h.rows(h.spec("absent"))

    assert await rows.get(RAW_TIER, 1) is None
    assert await rows.replace(RAW_TIER, 1, b"x") is False
    assert await rows.quarantine(RAW_TIER, 1, "core.series.row_unreadable") is False
    assert await rows.insert(RAW_TIER, 1, b"a") is True
    assert await rows.insert(RAW_TIER, 1, b"b") is False, "a taken second is refused"
    assert await rows.get(RAW_TIER, 1) == b"a"

    assert await rows.quarantine(RAW_TIER, 1, "core.series.row_unreadable") is True
    assert await rows.quarantined(RAW_TIER, 0, 10) == [1]
    await rows.insert(RAW_TIER, 2, b"c")
    await rows.quarantine(RAW_TIER, 2, "core.series.row_unreadable")
    assert await rows.quarantined(RAW_TIER, 0, 10, limit=1) == [1]
    await rows.delete_before(RAW_TIER, 3)
    assert await rows.quarantined(RAW_TIER, 0, 10) == []
    await rows.insert(RAW_TIER, 1, b"a")
    await rows.quarantine(RAW_TIER, 1, "core.series.row_unreadable")
    assert await rows.delete_before(RAW_TIER, 2) == 0, "no row left, only its quarantine"
    assert await rows.quarantined(RAW_TIER, 0, 10) == [], "a drop takes the quarantine too"


async def check_a_bucket_of_losses_alone_still_rolls_up(h: SeriesHarness) -> None:
    series = h.engine(h.spec("losses"))
    rows = h.rows(series.spec)

    # The first hour holds one round, moved aside before its hour rolled up.
    await series.compact(T0)  # the store is probed before its rows are damaged
    await rows.insert(RAW_TIER, int(T0.timestamp()), b"damaged")
    await rows.quarantine(RAW_TIER, int(T0.timestamp()), "core.series.row_unreadable")
    await series.append(T0 + HOUR, {"a": 1.0})
    await series.compact(T0 + 3 * HOUR)

    (two_hours,) = (await series.range(_all, T0, T0 + 2 * HOUR, 2 * HOUR))["a"]
    assert (two_hours.n, two_hours.missing) == (1, 1), "the first hour's loss is not skipped"


async def check_a_row_compaction_passed_is_swept_by_reencrypt(h: SeriesHarness) -> None:
    series = h.engine(h.spec("passed"))
    rows = h.rows(series.spec)
    await series.append(T0, {"a": 1.0})
    await series.compact(T0 + 2 * HOUR)  # the first hour is rolled up and passed

    damaged = int((T0 + 2 * MINUTE).timestamp())
    await rows.insert(RAW_TIER, damaged, b"damaged")

    unreadable = await _refused(series.range(_all, T0, T0 + 5 * MINUTE, MINUTE))
    assert unreadable.code == SERIES_ROW_UNREADABLE_CODE
    assert "reencrypt" in unreadable.summary, "compaction never opens a row it has passed"

    report = await series.reencrypt()
    assert report.quarantined == 1
    assert await rows.get(RAW_TIER, damaged) is None


async def check_a_rollup_moved_aside_keeps_its_tier_reach(h: SeriesHarness) -> None:
    series = h.engine(h.spec("reach"))
    rows = h.rows(series.spec)
    await series.append(T0, {"a": 1.0})
    await series.compact(T0 + 2 * HOUR)
    assert await rows.quarantine(3600, int(T0.timestamp()), "core.series.row_unreadable")

    late = await _refused(series.append(T0 + MINUTE, {"a": 2.0}))
    assert late.code == SERIES_POINT_LATE_CODE, "a rollup moved aside still marks its tier's reach"
    assert (await series.compact(T0 + 2 * HOUR)).rolled == {3600: 0}, "its hour is not rolled again"


async def check_rows_without_a_canary_are_set_aside(h: SeriesHarness) -> None:
    series = h.engine(h.spec("orphan"))
    rows = h.rows(series.spec)
    await series.append(T0, {"a": 1.0})
    await series.compact(T0 + 2 * HOUR)
    await rows.delete_before(RAW_TIER, _FAR)  # only the hourly rollup is left
    assert await rows.quarantine(CANARY_TIER, 0, "core.series.row_unreadable")
    rows.state.forget()  # as after a restart: the next call probes again

    # A spec without the hourly tier would never look there: the store still holds rows.
    other = h.engine(h.spec("orphan", rollups=(SeriesTier(step=2 * HOUR, keep=timedelta(days=90)),)))
    await other.append(T0 + 3 * HOUR, {"a": 2.0})

    assert await rows.get(3600, int(T0.timestamp())) is None, "rows of no known shape go aside"
    assert (await other.range(_all, T0, T0 + 4 * HOUR, 2 * HOUR))["a"][0].n == 1


SERIES_BATTERY: tuple[Check, ...] = (
    check_a_round_reads_back_as_step_summaries,
    check_rolled_and_raw_hours_give_the_same_buckets,
    check_a_second_holds_one_round,
    check_compaction_is_bounded_and_catches_up,
    check_retention_never_drops_what_is_not_rolled_up,
    check_a_selector_drops_and_merges_keys,
    check_a_read_refuses_what_it_cannot_answer_whole,
    check_a_gap_longer_than_raw_keep_refuses_nothing,
    check_raw_rows_are_cut_at_an_hour,
    check_a_bad_round_is_refused_before_it_is_stored,
    check_a_moved_sealed_row_does_not_open,
    check_locked_keys_refuse_every_call,
    check_reencrypt_reseals_every_row,
    check_a_store_keeps_its_shape,
    check_a_coarser_tier_waits_for_the_finer_one,
    check_a_lost_row_is_reported_not_hidden,
    check_a_future_round_cannot_advance_retention,
    check_a_row_already_quarantined_counts_once,
    check_a_damaged_canary_sets_the_store_aside,
    check_the_rows_answer_absent_rows,
    check_a_bucket_of_losses_alone_still_rolls_up,
    check_a_row_compaction_passed_is_swept_by_reencrypt,
    check_a_rollup_moved_aside_keeps_its_tier_reach,
    check_rows_without_a_canary_are_set_aside,
)
"""Every check; each leg runs them sealed and unsealed."""
