"""Conformance battery for the counter plane — the mock and every real backend.

Counters looked like the safest plane in the framework: four verbs, no query surface, five
adapters that each had a passing test file. What none of those files did was run the *same*
assertions against more than one backend, and the contract said nothing about the value
domain — so the in-memory mock, which counts with unbounded Python integers, quietly
accepted allocations that no real store can hold. Code written against the mock was correct
right up until production.

That is the specific failure this battery exists to prevent, and the reason it runs against
the mock too. A mock more permissive than the systems it stands in for does not merely fail
to catch bugs; it certifies them.

The claims, in the order a reader should meet them:

1. **a fresh counter starts at zero** — the first ``incr()`` returns 1, and nothing has to
   create it first;
2. **``incr(by=0)`` reads without moving, and without creating** — the only read the port
   offers, which the login lockout guard runs on every attempt;
3. **allocations are distinct and ascending**, singly and in batches;
4. **negative values are legal** — ``decr`` below zero, and a negative ``by``. Every backend
   already agreed here; nothing pinned it, so nothing stopped one from drifting;
5. **``reset`` is absolute**, and a reset outside the domain is refused *before* it is
   stored — the case where Redis silently accepted the write and broke the *next* caller;
6. **the value domain is int64 and leaving it changes nothing** — the divergence that
   started this: the mock accepted 2⁶³, Postgres refused as a precondition, Mongo and Redis
   refused as infrastructure, and Redis's ``reset`` did not refuse at all. An allocation's
   step is held to it as well as its sum, and a ``bool`` or a float is no counter value;
7. **a fixed allocation script gives one answer** — the whole sequence compared against a
   constant rather than property by property;
8. **two tenants across two suffixes are four disjoint sequences** — tenant and route live
   in the key, on a store that actually holds both tenants' rows;
9. **an allocation that overshoots the ceiling is refused whole**, next to one that lands
   exactly on it and is allowed;
10. **a ``ttl`` is a lifetime fixed when the counter is created** — a lapsed counter reads as
    absent, restarts from zero (once, however many writers race to restart it) and is not
    enumerated; no later increment extends it; a ``reset`` replaces it; a counter seeded from
    a pre-route legacy row takes the lifetime too; and a ``ttl`` out of range is refused.
11. **the authn source limit's reservation holds over the store** — concurrent attempts from
    one source past its threshold are refused, however many arrive at once, because each one
    increments before its check runs; and every unit not kept as a failure comes back.

The lifetime checks need time to pass. Each leg says how through :attr:`CounterHarness.wait`:
the live backends sleep through a short real lifetime, and the mock advances a frozen clock,
which is also the proof that its expiry follows the bound time source.

On (6) and (9) the battery asserts what every backend can honestly promise: the allocation
is refused and the stored value is untouched. Measured against live servers, no engine
wraps. Where the adapter knows the result up front — any ``reset``, and Firestore's
read-modify-write — it must be the shared ``counter_value_out_of_range``. Where the store
does the arithmetic atomically the adapter cannot know before asking, so the *kind* of
refusal is still the backend's own; that residue is deliberate, catalogued in
``forze_dst.conformance.catalog`` with its consequence spelled out, and named here rather
than papered over with error-message sniffing.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from ipaddress import IPv6Address
from typing import Any, final
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.counter import (
    COUNTER_MAX_TTL,
    COUNTER_MAX_VALUE,
    COUNTER_MIN_VALUE,
    COUNTER_VALUE_OUT_OF_RANGE_CODE,
)
from forze.application.integrations.authn import (
    LOCKOUT_TTL_SKEW,
    SourceLimitConfig,
    SourceLimiter,
)
from forze.base.exceptions import CoreException, ExceptionKind
from forze_dst.conformance.counters import (
    EXPECTED_ALLOCATION,
    EXPECTED_CEILING_PORTABLE,
    EXPECTED_PARTITIONS,
    run_counter_allocation,
    run_counter_ceiling,
    run_counter_partitions,
)

# ----------------------- #

TTL = timedelta(seconds=1.5)
"""The lifetime the expiry checks use — short enough to wait out on a live backend, long
enough that a write a few round trips later still lands inside it."""

LAPSE = TTL + timedelta(milliseconds=400)
"""How long the checks wait for a :data:`TTL` lifetime to end: the lifetime plus a margin."""


async def _sleep(delta: timedelta) -> None:
    await asyncio.sleep(delta.total_seconds())


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class CounterHarness:
    """One counter adapter under test, plus a fresh-suffix factory.

    Every check works on its own suffix so a battery run is order-independent and one
    check's leftovers cannot make another pass.
    """

    counter: Any
    """The :class:`CounterPort` implementation."""

    suffix: Callable[[str], str]
    """A suffix unique to this run, so checks never collide across a shared backend."""

    admin: Any = None
    """Optional :class:`CounterAdminPort`; checks that need it skip when absent."""

    wait: Callable[[timedelta], Awaitable[None]] = _sleep
    """Let this much of the backend's clock pass. Live backends sleep; the mock leg advances
    the frozen clock it binds, so its lifetimes run on the time source like everything else."""

    legacy: Callable[[str, int], Awaitable[None]] | None = None
    """Store a counter for a suffix the way the backend keyed it before the route fold.

    Only the stores that had such a past (Postgres, Mongo, Firestore) supply it; the check
    that needs it skips elsewhere."""

    checks_steps: bool = True
    """Whether the adapter checks a step (``by``, ``size``) against the range before the store
    sees it, and so refuses an out-of-range step the shared way.

    Postgres, Redis and Mongo hand the step to the store, which refuses it and changes nothing,
    but with a kind of its own; their legs set this ``False``. That is a known gap, not a
    divergence the contract allows: the step is known up front."""

    for_tenant: Callable[[UUID], Any] | None = None
    """Optional factory building a counter bound to a given tenant, over the SAME store.

    Tenant isolation is only observable when both tenants share one backing store — a leg
    that hands out two separately-namespaced counters would prove nothing. A leg that
    cannot build one skips the partition check visibly rather than passing it silently.
    """


Check = Callable[[CounterHarness], Awaitable[None]]


# ....................... #


async def check_a_fresh_counter_starts_at_zero(h: CounterHarness) -> None:
    suffix = h.suffix("fresh")

    assert await h.counter.incr(suffix=suffix) == 1
    assert await h.counter.incr(suffix=suffix) == 2


# ....................... #


async def check_incr_by_zero_reads_without_moving(h: CounterHarness) -> None:
    """The port has no read verb, so ``incr(0)`` is the read — and the lockout guard uses it.

    It must not advance the counter (whether it creates one is the next check's business).
    """

    suffix = h.suffix("read")
    await h.counter.incr(by=7, suffix=suffix)

    assert await h.counter.incr(by=0, suffix=suffix) == 7
    assert await h.counter.incr(by=0, suffix=suffix) == 7
    assert await h.counter.incr(suffix=suffix) == 8


# ....................... #


async def check_a_zero_increment_creates_nothing(h: CounterHarness) -> None:
    """A read of an absent counter leaves nothing behind.

    The lockout guard reads on every login attempt, under a suffix derived from whatever
    login string the client sent. A read that created the counter turned every attempt —
    for a login that does not exist, which never failed — into a key that is never removed,
    and handed an unauthenticated client the size of the key space.
    """

    suffix = h.suffix("zero")

    assert await h.counter.incr(by=0, suffix=suffix) == 0
    assert await h.counter.decr(by=0, suffix=suffix) == 0

    if h.admin is not None:
        listed = {entry.suffix for entry in await h.admin.list_counters()}

        assert suffix not in listed, "a read must not materialize a partition"

    assert await h.counter.incr(suffix=suffix) == 1


# ....................... #


async def check_allocations_are_distinct_and_ascending(h: CounterHarness) -> None:
    suffix = h.suffix("alloc")

    first = await h.counter.incr(suffix=suffix)
    batch = await h.counter.incr_batch(3, suffix=suffix)
    after = await h.counter.incr(suffix=suffix)

    assert batch == [first + 1, first + 2, first + 3]
    assert after == batch[-1] + 1
    assert len({first, *batch, after}) == 5, "no value may be handed out twice"


# ....................... #


async def check_a_batch_of_one_is_legal_and_zero_is_not(h: CounterHarness) -> None:
    suffix = h.suffix("batch1")

    assert len(await h.counter.incr_batch(1, suffix=suffix)) == 1

    with pytest.raises(CoreException, match="at least 1"):
        await h.counter.incr_batch(0, suffix=suffix)


# ....................... #


async def check_counters_may_go_negative(h: CounterHarness) -> None:
    """Counters are not natural numbers, and every backend already agreed — but nothing
    pinned it, so nothing would have caught one drifting to a clamp or a refusal."""

    below = h.suffix("below")
    assert await h.counter.decr(suffix=below) == -1
    assert await h.counter.decr(by=4, suffix=below) == -5

    negative_by = h.suffix("negby")
    assert await h.counter.incr(by=-5, suffix=negative_by) == -5

    assert await h.counter.reset(-42, suffix=h.suffix("negreset")) == -42


# ....................... #


async def check_reset_is_absolute(h: CounterHarness) -> None:
    suffix = h.suffix("reset")
    await h.counter.incr(by=100, suffix=suffix)

    assert await h.counter.reset(4, suffix=suffix) == 4
    assert await h.counter.incr(suffix=suffix) == 5

    # Absolute, not additive — re-applying the same reset is idempotent, which is what lets
    # a portable import replay without inflating the sequence.
    assert await h.counter.reset(4, suffix=suffix) == 4
    assert await h.counter.incr(suffix=suffix) == 5


# ....................... #


async def check_a_reset_outside_the_domain_is_refused_before_it_is_stored(
    h: CounterHarness,
) -> None:
    """The value is known up front, so every backend must refuse it with the same error.

    Redis previously accepted it — ``GETSET`` is not bounds-checked — and the counter then
    broke on the *next* allocation, in a different call, for a different caller. A refusal
    that arrives late and elsewhere is worse than no refusal at all.
    """

    suffix = h.suffix("bigreset")
    await h.counter.incr(by=5, suffix=suffix)

    for value in (COUNTER_MAX_VALUE + 1, COUNTER_MIN_VALUE - 1, 2**70):
        with pytest.raises(CoreException) as refused:
            await h.counter.reset(value, suffix=suffix)

        assert refused.value.code == COUNTER_VALUE_OUT_OF_RANGE_CODE

    # Untouched, and still usable — the refusal did not poison it.
    assert await h.counter.incr(suffix=suffix) == 6


# ....................... #


async def check_the_value_domain_is_int64(h: CounterHarness) -> None:
    """The divergence this battery was written for.

    The mock counted past 2⁶³ happily; no real backend can. What every backend can promise
    is asserted here: the allocation is refused, and the counter is left exactly where it
    was — so a caller that retries or falls back is reasoning about a value that still means
    something.
    """

    high = h.suffix("hi")
    assert await h.counter.reset(COUNTER_MAX_VALUE, suffix=high) == COUNTER_MAX_VALUE

    with pytest.raises(CoreException):
        await h.counter.incr(suffix=high)

    assert await h.counter.incr(by=0, suffix=high) == COUNTER_MAX_VALUE, "refused, not applied"

    low = h.suffix("lo")
    assert await h.counter.reset(COUNTER_MIN_VALUE, suffix=low) == COUNTER_MIN_VALUE

    with pytest.raises(CoreException):
        await h.counter.decr(suffix=low)

    assert await h.counter.incr(by=0, suffix=low) == COUNTER_MIN_VALUE

    # A batch that would cross the ceiling is refused whole — no partial allocation.
    edge = h.suffix("edge")
    await h.counter.reset(COUNTER_MAX_VALUE - 1, suffix=edge)

    with pytest.raises(CoreException):
        await h.counter.incr_batch(5, suffix=edge)

    assert await h.counter.incr(by=0, suffix=edge) == COUNTER_MAX_VALUE - 1


# ....................... #


async def check_a_non_integer_is_never_a_counter_value(h: CounterHarness) -> None:
    """``bool`` is an ``int`` to Python and ``True`` sits inside the range, so a range check
    alone lets a counter hold ``True``. A ``bool``, a float, ``None`` or a string, as a value
    or as a step, is refused with the shared precondition on every engine, before anything is
    stored or compared. A
    ``decr`` checks its step before negating it: ``-True`` is the ``int`` -1."""

    suffix = h.suffix("bool")
    await h.counter.reset(5, suffix=suffix)

    for write in (
        lambda: h.counter.reset(True, suffix=suffix),
        lambda: h.counter.reset(False, suffix=suffix),
        lambda: h.counter.reset(1.5, suffix=suffix),
        lambda: h.counter.incr(by=True, suffix=suffix),
        lambda: h.counter.incr(by=1.5, suffix=suffix),
        lambda: h.counter.incr_batch(size=True, suffix=suffix),
        lambda: h.counter.decr(by=True, suffix=suffix),
        lambda: h.counter.decr(by=1.5, suffix=suffix),
        # Not comparable with an int at all: refused the same way, never a raw ``TypeError``.
        lambda: h.counter.incr(by=None, suffix=suffix),
        lambda: h.counter.incr(by="1", suffix=suffix),
        lambda: h.counter.incr_batch(size=None, suffix=suffix),
        lambda: h.counter.incr_batch(size="2", suffix=suffix),
        lambda: h.counter.decr(by=None, suffix=suffix),
    ):
        with pytest.raises(CoreException, match="a counter holds an integer") as refused:
            await write()

        assert refused.value.kind is ExceptionKind.PRECONDITION

    value = await h.counter.incr(by=0, suffix=suffix)

    assert (value, type(value)) == (5, int), "nothing was stored"


# ....................... #


async def check_a_step_outside_the_range_is_refused_even_when_the_sum_is_inside(
    h: CounterHarness,
) -> None:
    """The step itself is a value the store must hold, not only the sum it produces.

    From -1, a step one past the largest value lands exactly on it, so a check of the sum
    alone accepts a step no backend can take as an argument. Refused with the shared
    ``counter_value_out_of_range`` where the adapter checks the step
    (:attr:`CounterHarness.checks_steps`), and by the store elsewhere.
    """

    suffix = h.suffix("step")
    await h.counter.reset(-1, suffix=suffix)

    for step in (
        lambda: h.counter.incr(by=COUNTER_MAX_VALUE + 1, suffix=suffix),
        lambda: h.counter.incr_batch(size=COUNTER_MAX_VALUE + 1, suffix=suffix),
        lambda: h.counter.decr(by=COUNTER_MIN_VALUE, suffix=suffix),
    ):
        with pytest.raises(CoreException) as refused:
            await step()

        if h.checks_steps:
            assert refused.value.code == COUNTER_VALUE_OUT_OF_RANGE_CODE

    assert await h.counter.incr(by=0, suffix=suffix) == -1, "nothing was stored"


# ....................... #


async def check_suffixes_are_independent_partitions(h: CounterHarness) -> None:
    one, two = h.suffix("part1"), h.suffix("part2")

    await h.counter.incr(by=10, suffix=one)
    await h.counter.incr(by=3, suffix=two)

    assert await h.counter.incr(by=0, suffix=one) == 10
    assert await h.counter.incr(by=0, suffix=two) == 3


async def check_the_frozen_allocation_script_gives_one_answer(h: CounterHarness) -> None:
    """The differential as a value comparison: one script, one outcome, every engine.

    The checks above assert properties one at a time, which is how a plane ends up with
    five adapters that each pass their own file and none that were ever compared. This runs
    a fixed sequence and compares the whole result to a constant — so the mock leg fails in
    the unit suite the moment it stops agreeing with a Postgres nobody started.
    """

    outcome = await run_counter_allocation(h.counter, suffix=h.suffix("script"))

    assert outcome == EXPECTED_ALLOCATION


# ....................... #


async def check_tenants_and_suffixes_are_four_disjoint_sequences(h: CounterHarness) -> None:
    """Tenant AND route live in the key — asserted across backends, not just on the oracle.

    The mock gets this right for a reason that does not generalise: it hard-partitions its
    store per tenant, so a shared-store leak is unrepresentable there. Only a real backend
    holding both tenants' rows in one table can actually demonstrate the rule, which is why
    this check needs a factory rather than the harness's single counter.
    """

    if h.for_tenant is None:
        pytest.skip("this leg cannot build two tenant-bound counters over one shared store")

    outcome = await run_counter_partitions(
        h.for_tenant,
        tenants=(uuid4(), uuid4()),
        suffixes=(h.suffix("one"), h.suffix("two")),
    )

    assert outcome == EXPECTED_PARTITIONS


# ....................... #


async def check_crossing_the_ceiling_is_refused_whole(h: CounterHarness) -> None:
    """A multi-step allocation that overshoots the ceiling, and the control that lands on it.

    ``check_the_value_domain_is_int64`` moves by one from the ceiling itself. That never
    tests a *crossing*: from one below, an ``incr()`` succeeds and lands exactly on the
    ceiling, and only a larger step can go over. Both live here, because "refused" only
    means something next to an allocation of the same shape that is still allowed.

    Every engine refuses and leaves the counter untouched. None of them wraps — measured,
    not assumed. What they do not agree on is the KIND of refusal, which is why
    :meth:`CeilingOutcome.portable` leaves it out of the comparison and the catalog records
    it per engine instead.
    """

    outcome = await run_counter_ceiling(h.counter, suffix=h.suffix("cross"))

    assert outcome.portable() == EXPECTED_CEILING_PORTABLE


# ....................... #


async def check_a_lapsed_counter_reads_as_absent(h: CounterHarness) -> None:
    """Past its lifetime a counter is gone: it reads 0, restarts from 0, and is not listed.

    Every write verb takes the ``ttl`` — ``incr``, ``incr_batch`` and ``decr`` alike — and a
    later write *without* one leaves the lifetime the counter was created with.
    """

    one, batch, down, race, kept = (
        h.suffix(name) for name in ("lapse1", "lapse2", "lapse3", "race", "kept")
    )

    assert await h.counter.incr(by=5, suffix=one, ttl=TTL) == 5
    assert await h.counter.incr(suffix=one) == 6, "a live counter keeps counting"
    assert await h.counter.incr_batch(3, suffix=batch, ttl=TTL) == [1, 2, 3]
    assert await h.counter.decr(suffix=down, ttl=TTL) == -1
    assert await h.counter.incr(by=9, suffix=race, ttl=TTL) == 9
    assert await h.counter.incr(suffix=kept) == 1

    await h.wait(LAPSE)

    for suffix in (one, batch, down, race):
        assert await h.counter.incr(by=0, suffix=suffix) == 0, "a lapsed counter reads as 0"

    if h.admin is not None:
        listed = {entry.suffix for entry in await h.admin.list_counters()}

        assert kept in listed
        assert not listed & {one, batch, down, race}, "a lapsed counter must not be enumerated"

    # Every write verb restarts a lapsed counter from zero, with the lifetime it passes.
    assert await h.counter.incr(suffix=one, ttl=TTL) == 1
    assert await h.counter.incr_batch(2, suffix=batch, ttl=TTL) == [1, 2]
    assert await h.counter.decr(suffix=down, ttl=TTL) == -1
    assert await h.counter.incr(suffix=kept) == 2, "a counter without a ttl never lapses"

    # Writers racing to restart one lapsed counter: it restarts once, and no step is lost. The
    # restart's lifetime is long because a contended store (Firestore retries with backoff)
    # can take longer than TTL to serialize five writers, and a counter that lapsed *again*
    # mid-race would rightly restart twice.
    restarts = await asyncio.gather(
        *(h.counter.incr(suffix=race, ttl=TTL * 40) for _ in range(5)),
    )

    assert sorted(restarts) == [1, 2, 3, 4, 5], restarts

    await h.wait(LAPSE)

    for suffix in (one, batch, down):
        assert await h.counter.incr(by=0, suffix=suffix) == 0, "the restart took its lifetime"


# ....................... #


async def check_later_writes_do_not_extend_a_lifetime(h: CounterHarness) -> None:
    """The lifetime is fixed at creation — the fixed-window rule.

    A busy window that refreshed its expiry on every write would never end while traffic
    kept arriving, which for a lockout means a login under steady attack stays locked past
    every window boundary. Nor does a ``ttl`` on a later write put a lifetime on a counter
    created without one: a permanent sequence must not start expiring because one caller
    passed a ``ttl``.
    """

    window, permanent = h.suffix("window"), h.suffix("permanent")

    assert await h.counter.incr(suffix=window, ttl=TTL) == 1
    assert await h.counter.incr(suffix=permanent) == 1
    assert await h.counter.incr(suffix=permanent, ttl=TTL) == 2

    await h.wait(TTL / 2)

    assert await h.counter.incr(suffix=window, ttl=TTL) == 2
    assert await h.counter.incr_batch(2, suffix=window, ttl=TTL) == [3, 4]

    # Past the creation lifetime, still inside the one a refresh would have granted.
    await h.wait(LAPSE - TTL / 2)

    assert await h.counter.incr(by=0, suffix=window) == 0, "the lifetime was extended"
    assert await h.counter.incr(by=0, suffix=permanent) == 2, "a later ttl was applied"


# ....................... #


async def check_reset_replaces_the_lifetime(h: CounterHarness) -> None:
    """``reset`` is absolute in value *and* lifetime: its ``ttl`` starts afresh, and a reset
    without one leaves a counter that never expires."""

    timed, cleared = h.suffix("rttl"), h.suffix("rclear")

    assert await h.counter.reset(7, suffix=timed, ttl=TTL) == 7
    assert await h.counter.incr(suffix=cleared, ttl=TTL) == 1
    assert await h.counter.reset(3, suffix=cleared) == 3

    await h.wait(LAPSE)

    assert await h.counter.incr(by=0, suffix=timed) == 0
    assert await h.counter.incr(by=0, suffix=cleared) == 3


# ....................... #


async def check_a_ttl_that_has_already_ended_is_refused(h: CounterHarness) -> None:
    """A zero or negative lifetime would store a counter expired as it is written; every
    backend refuses it the same way, before anything is stored."""

    suffix = h.suffix("badttl")

    writes = (
        (h.counter.incr, {}),
        (h.counter.incr_batch, {"size": 2}),
        (h.counter.decr, {}),
        (h.counter.reset, {"value": 5}),
    )

    for ttl in (timedelta(0), timedelta(seconds=-1)):
        for write, args in writes:
            with pytest.raises(CoreException) as refused:
                await write(suffix=suffix, ttl=ttl, **args)

            assert refused.value.kind is ExceptionKind.PRECONDITION

    assert await h.counter.incr(suffix=suffix) == 1, "nothing was stored"


# ....................... #


async def check_a_counter_seeded_from_a_legacy_row_takes_the_lifetime(h: CounterHarness) -> None:
    """The first write to a pre-route counter creates its new row — so it takes the ``ttl``.

    The seed is a creation on every backend, and a seed written without the lifetime would
    leave the counter live forever while every other creation lapses.
    """

    if h.legacy is None:
        pytest.skip("this backend never keyed counters without the route")

    suffix = h.suffix("legacy")
    await h.legacy(suffix, 41)

    assert await h.counter.incr(by=0, suffix=suffix) == 41, "the legacy value stands in"
    assert await h.counter.incr(suffix=suffix, ttl=TTL) == 42, "and the sequence continues"

    await h.wait(LAPSE)

    assert await h.counter.incr(by=0, suffix=suffix) == 0, "the seeded counter took the ttl"
    assert await h.counter.incr(suffix=suffix) == 1


# ....................... #


async def check_a_ttl_beyond_the_maximum_is_refused(h: CounterHarness) -> None:
    """Every backend adds the lifetime to a clock; past :data:`COUNTER_MAX_TTL` that overflows
    a timestamp somewhere, so it is refused up front, the same way everywhere."""

    suffix = h.suffix("hugettl")

    for ttl in (COUNTER_MAX_TTL + timedelta(days=1), timedelta.max):
        with pytest.raises(CoreException) as refused:
            await h.counter.incr(suffix=suffix, ttl=ttl)

        assert refused.value.kind is ExceptionKind.PRECONDITION

    assert await h.counter.incr(suffix=suffix, ttl=COUNTER_MAX_TTL) == 1, "the maximum is legal"


# ....................... #


async def check_source_limit_reserves_before_the_check(h: CounterHarness) -> None:
    """Five attempts from one source arrive together, two may fail: two are admitted.

    The source limit counts a failure before the check runs, so the bound holds under any
    concurrency on one process and across a fleet sharing the store; a count taken after the
    check would let every request that arrived during the check through. A window spanning the
    whole counter lifetime keeps the burst inside one bucket on a live clock, and a burst no
    wider than the smallest leg's connection pool keeps it to the counter's own answers.
    """

    limiter = SourceLimiter(
        counter=h.counter,
        config=SourceLimitConfig(threshold=2, window=COUNTER_MAX_TTL - LOCKOUT_TTL_SKEW),
    )
    # A fresh source per run, so runs never share a bucket on a shared backend.
    address = IPv6Address(uuid4().int)
    entered = asyncio.Event()
    admitted: list[int] = []

    async def one(index: int) -> str:
        try:
            async with limiter.attempt(address) as attempt:
                admitted.append(index)

                if len(admitted) == 2:
                    entered.set()

                # Bounded, so a store that admits fewer fails the check instead of hanging it.
                async with asyncio.timeout(30):
                    await entered.wait()

                attempt.fail()

        except CoreException as error:
            return str(error.code)

        return "failed"

    outcomes = await asyncio.gather(*(one(i) for i in range(5)))

    assert sorted(outcomes) == ["failed"] * 2 + ["source_limited"] * 3, outcomes

    # Full now: one more is refused, and its refusal gives its unit back.
    for _ in range(2):
        with pytest.raises(CoreException) as refused:
            async with limiter.attempt(address):
                pass

        assert refused.value.code == "source_limited"

    # An attempt that does not fail gives its unit back: more of them pass than the threshold.
    await limiter.forget(address)

    for _ in range(5):
        async with limiter.attempt(address):
            pass

    async with limiter.attempt(address) as attempt:
        attempt.fail()


COUNTER_BATTERY: tuple[Check, ...] = (
    check_a_fresh_counter_starts_at_zero,
    check_incr_by_zero_reads_without_moving,
    check_a_zero_increment_creates_nothing,
    check_allocations_are_distinct_and_ascending,
    check_a_batch_of_one_is_legal_and_zero_is_not,
    check_counters_may_go_negative,
    check_reset_is_absolute,
    check_a_reset_outside_the_domain_is_refused_before_it_is_stored,
    check_the_value_domain_is_int64,
    check_crossing_the_ceiling_is_refused_whole,
    check_a_non_integer_is_never_a_counter_value,
    check_a_step_outside_the_range_is_refused_even_when_the_sum_is_inside,
    check_suffixes_are_independent_partitions,
    check_tenants_and_suffixes_are_four_disjoint_sequences,
    check_the_frozen_allocation_script_gives_one_answer,
    check_a_lapsed_counter_reads_as_absent,
    check_later_writes_do_not_extend_a_lifetime,
    check_reset_replaces_the_lifetime,
    check_a_counter_seeded_from_a_legacy_row_takes_the_lifetime,
    check_a_ttl_that_has_already_ended_is_refused,
    check_a_ttl_beyond_the_maximum_is_refused,
    check_source_limit_reserves_before_the_check,
)
"""Every check. The mock runs them as a unit test; each real backend runs them live."""
