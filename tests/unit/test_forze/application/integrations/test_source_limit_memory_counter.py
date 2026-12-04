"""The source limit's in-process store: the counter battery's ttl rules, and a bounded size.

The store is a private counter, never registered as a backend, so it runs the battery's checks
on ``incr``, ``decr``, ``reset`` and lifetimes. It leaves out the checks that decrement an absent
counter below zero and the int64-domain checks on purpose: its ``decr`` creates nothing and stops
at zero, so the give-back of a count evicted while its check was in flight cannot hand a source
extra attempts.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from forze.application.integrations.authn.source_limit import (
    _InProcessCounter,  # pyright: ignore[reportPrivateUsage]
)
from forze.base.primitives import FrozenTimeSource, bind_time_source
from tests.support import counter_conformance as battery
from tests.support.counter_conformance import Check, CounterHarness

pytestmark = pytest.mark.unit

# ----------------------- #

CHECKS: tuple[Check, ...] = (
    battery.check_a_fresh_counter_starts_at_zero,
    battery.check_incr_by_zero_reads_without_moving,
    battery.check_a_zero_increment_creates_nothing,
    battery.check_allocations_are_distinct_and_ascending,
    battery.check_a_batch_of_one_is_legal_and_zero_is_not,
    battery.check_reset_is_absolute,
    battery.check_suffixes_are_independent_partitions,
    battery.check_later_writes_do_not_extend_a_lifetime,
    battery.check_reset_replaces_the_lifetime,
    battery.check_a_ttl_that_has_already_ended_is_refused,
    battery.check_a_ttl_beyond_the_maximum_is_refused,
    battery.check_source_limit_reserves_before_the_check,
)


@pytest.fixture
def clock() -> FrozenTimeSource:
    return FrozenTimeSource(datetime(2026, 1, 1, tzinfo=UTC))


@pytest.mark.parametrize("check", CHECKS, ids=lambda check: check.__name__)
async def test_counter_battery(check: Check, clock: FrozenTimeSource) -> None:
    run = uuid4().hex[:8]

    async def _advance(delta: timedelta) -> None:
        clock.instant += delta

    harness = CounterHarness(
        counter=_InProcessCounter(max_entries=1024),
        suffix=lambda name: f"{name}-{run}",
        wait=_advance,
    )

    with bind_time_source(clock):
        await check(harness)


# ....................... #


class TestBounds:
    async def test_past_max_entries_the_least_recently_used_source_goes(self) -> None:
        counter = _InProcessCounter(max_entries=2)

        await counter.incr(suffix="a")
        await counter.incr(suffix="b")
        await counter.incr(0, suffix="a")  # touched: b is now the oldest
        await counter.incr(suffix="c")

        assert await counter.incr(0, suffix="a") == 1
        assert await counter.incr(0, suffix="b") == 0, "evicted"
        assert await counter.incr(0, suffix="c") == 1

    async def test_a_source_touched_this_window_outlives_one_from_an_earlier_window(
        self, clock: FrozenTimeSource
    ) -> None:
        counter = _InProcessCounter(max_entries=2)
        ttl = timedelta(minutes=16)

        with bind_time_source(clock):
            await counter.incr(suffix="old", ttl=ttl)
            await counter.incr(suffix="busy", ttl=ttl)
            clock.instant += timedelta(minutes=15)
            await counter.incr(suffix="busy", ttl=ttl)
            await counter.incr(suffix="new", ttl=ttl)

            assert await counter.incr(0, suffix="busy") == 2
            assert await counter.incr(0, suffix="old") == 0

    async def test_decr_never_creates_and_never_goes_below_zero(
        self, clock: FrozenTimeSource
    ) -> None:
        counter = _InProcessCounter(max_entries=4)
        ttl = timedelta(minutes=16)

        with bind_time_source(clock):
            assert await counter.decr(suffix="absent", ttl=ttl) == 0
            assert await counter.incr(0, suffix="absent") == 0

            # Created by this increment, so it takes this increment's lifetime.
            await counter.incr(suffix="absent", ttl=ttl)
            clock.instant += ttl

            assert await counter.incr(0, suffix="absent") == 0

        await counter.incr(suffix="one")
        assert await counter.decr(suffix="one") == 0
        assert await counter.decr(suffix="one") == 0, "a second give-back cannot go negative"
