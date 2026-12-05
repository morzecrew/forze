"""Lifetime leadership: one replica runs a body for as long as it holds a renewing lease.

Every replica campaigns for a lease on the distributed-lock ports. The one that holds it runs
the body in a task, renews the lease while the body runs, and tells the body through its
:class:`Term` when the term is ending — early enough that the body's grace period finishes
before the lease could lapse. The lease is released only once the body is done, so a successor
takes over within one campaign interval rather than a full TTL — unless the release fails, and
the lease lapses at its TTL.

Each term acquires under its own owner string, the caller's ``owner`` plus a fresh nonce,
because a lock backend compares owners by string alone: a late release or renewal from an old
term then never touches a newer holder's lease, even when two replicas were given the same
``owner``.
"""

from __future__ import annotations

import asyncio
import math
import threading
import weakref
from collections.abc import Awaitable, Callable, Iterable
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, cast, final

import attrs

from forze.application.contracts.dlock import (
    FENCE_EXHAUSTED_CODE,
    FENCE_OUT_OF_RANGE_CODE,
    AcquiredLock,
    DistributedLockCommandPort,
    DistributedLockQueryPort,
    DistributedLockSpec,
    FenceAdvancing,
)
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.tenancy import require_tenant_global
from forze.application.execution.background import (
    BackgroundLoopControl,
    is_terminal_crash,
    run_supervised,
)
from forze.application.execution.context import ExecutionContext
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import StrKey, current_entropy_source, monotonic
from forze.base.validators import require_bool_flags
from forze_kits.lifecycle._logger import logger

if TYPE_CHECKING:
    from opentelemetry.metrics import CallbackOptions, Meter

# ----------------------- #

TermEnd = Literal["lost", "expiring", "stopped", "yielded", "returned", "raised", "unclaimed"]
"""Why a term ended.

- ``lost`` — a renewal answered that the lease is gone; the body is cancelled at once.
- ``expiring`` — the soft deadline passed with no successful renewal the step has processed,
  noticed by the step or by the body's own :meth:`Term.live` check, whichever comes first; the
  body is cancelled ``release_timeout`` before the hard deadline, so its unwind is done by then.
- ``stopped`` — the step is stopping; the body is cancelled after ``yield_grace``, or
  ``release_timeout`` before the hard deadline if that comes first.
- ``yielded`` — another replica asked for the lease; cancelled as for ``stopped``.
- ``returned`` — the body returned on its own.
- ``raised`` — the body raised; the supervisor backs off before the next campaign.
- ``unclaimed`` — the ``claim`` hook found the term's token already claimed.
"""

Handoff = Literal["none", "on_request"]
"""Whether a replica that prefers the unit may ask the holder to yield it."""

LEADERSHIP_HELD_GAUGE = "forze.leadership.held"
LEADERSHIP_TERMS_ENDED_COUNTER = "forze.leadership.terms_ended"

_WANT_SUFFIX: Final[str] = ":want"
"""What a unit's handoff lock adds to its lease key; refused at the end of a lease key."""

_DEFER_INTERVALS: Final[int] = 3
"""Campaign intervals the lease may stay free before replicas stop deferring to an asker."""

_ASK_ATTEMPTS: Final[int] = 3
"""Consecutive campaigns an asker may miss before it releases the want-lock."""

_PERMANENT_CODES: Final[frozenset[str]] = frozenset({FENCE_EXHAUSTED_CODE, FENCE_OUT_OF_RANGE_CODE})
"""Refusals no retry can clear, which stop the campaign like a ``configuration`` error."""

_STOP_SLACK: Final[timedelta] = timedelta(seconds=1)
"""Room in the loop's stop budget beyond its bounded steps, for scheduling."""


# ....................... #


class _Unanswered(TimeoutError):
    """An acquire the step stopped waiting for; it may still land, and is settled apart."""


def _retrieve(task: asyncio.Future[Any]) -> None:
    """Collect a cancelled call's outcome, so one that raised on its way out is not reported
    as never retrieved."""

    if not task.cancelled():
        task.exception()


def _positive(name: str, value: timedelta) -> None:
    if value.total_seconds() <= 0:
        raise exc.configuration(f"Leadership {name} must be positive")


def _non_negative(name: str, value: timedelta) -> None:
    if value.total_seconds() < 0:
        raise exc.configuration(f"Leadership {name} must not be negative")


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class LeadershipSpec:
    """What a leadership step campaigns for, and how its terms are timed.

    Validated when built: a term's renewal interval, grace, unwind and clock margin must fit
    inside the lease, so a body told its term is ending — and, if it overruns, cancelled — is
    done before the lease could lapse; and a replica must campaign more often than a lease
    lives.
    """

    lock: DistributedLockSpec
    """The lock the lease lives on. Its ``ttl`` is the lease's length;
    ``requires_fencing_token`` makes a backend without fencing tokens fail closed, and
    ``requires_fence_advance`` (needed by ``fence_floor``) one that cannot advance them."""

    key: str
    """The lease's key. Every replica campaigning for the same unit of work uses the same key.
    It may not end in ``:want``, the suffix of a unit's handoff lock."""

    renew_every: timedelta | None = None
    """How often the holder renews the lease. ``None`` renews every third of ``lock.ttl``."""

    campaign_every: timedelta = timedelta(seconds=2)
    """How often a replica that does not hold the lease tries to acquire it; also the bound on
    each campaign call — ``may_campaign``, ``prefer``, ``fence_floor``, a lock read — and on the
    holder's handoff check."""

    margin: timedelta = timedelta(seconds=1)
    """Allowance for the lock backend's clock and the network.

    A term's hard deadline is ``lock.ttl - margin`` after the latest successful renewal was
    sent. The backend keeps the lease's expiry on its own clock, so a step of that clock
    forward ends the lease early; size the margin for the deployment's clock discipline.
    """

    yield_grace: timedelta = timedelta(seconds=5)
    """How long a body gets to finish after its term ends, before it is cancelled. Never cut
    short while renewals succeed; when they fail, cut at ``release_timeout`` before the hard
    deadline."""

    release_timeout: timedelta = timedelta(seconds=1)
    """How long a cancelled body gets to finish. One that takes longer keeps the lease until it
    lapses, unreleased. Also the bound on each release call, and no longer than
    ``yield_grace``."""

    verify: bool = False
    """Make :meth:`Term.held` also read the lease's owner from the backend."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "verify")

        if not self.key:
            raise exc.configuration("Leadership key must not be empty")

        if self.key.endswith(_WANT_SUFFIX):
            # Another step's handoff asks for its unit on `<its key>:want`; a lease on such a
            # key would share that lock.
            raise exc.configuration(
                f"Leadership key must not end in {_WANT_SUFFIX!r}: that is the handoff lock of "
                f"the unit {self.key.removesuffix(_WANT_SUFFIX)!r}",
                code="leadership.key_reserved",
            )

        _positive("campaign_every", self.campaign_every)
        _positive("release_timeout", self.release_timeout)
        _non_negative("margin", self.margin)
        _non_negative("yield_grace", self.yield_grace)

        if self.renew_every is not None:
            _positive("renew_every", self.renew_every)

        if self.release_timeout > self.yield_grace:
            raise exc.configuration(
                "Leadership release_timeout must not exceed yield_grace: a body is cancelled "
                "release_timeout before the hard deadline, which must not come before it is told",
                details={
                    "release_timeout": str(self.release_timeout),
                    "yield_grace": str(self.yield_grace),
                },
            )

        if (
            self.renew_interval + self.yield_grace + self.release_timeout + self.margin
            >= self.lock.ttl
        ):
            raise exc.configuration(
                "Leadership renew_every + yield_grace + release_timeout + margin must be shorter "
                "than the lock's ttl, so a term's grace and its unwind end before the lease could "
                "lapse",
                details={
                    "renew_every": str(self.renew_interval),
                    "yield_grace": str(self.yield_grace),
                    "release_timeout": str(self.release_timeout),
                    "margin": str(self.margin),
                    "ttl": str(self.lock.ttl),
                },
            )

        if self.campaign_every >= self.lock.ttl:
            raise exc.configuration(
                "Leadership campaign_every must be shorter than the lock's ttl",
                details={"campaign_every": str(self.campaign_every), "ttl": str(self.lock.ttl)},
            )

    # ....................... #

    @property
    def renew_interval(self) -> timedelta:
        """The renewal interval in force: ``renew_every``, or a third of the lock's ttl."""

        return self.renew_every if self.renew_every is not None else self.lock.ttl / 3


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class Term:
    """One replica's hold on the lease, from its acquire until its body is done.

    The body watches :attr:`ended` — or checks :meth:`live` between units of work — and
    finishes the unit in hand when it is set. It passes :attr:`token` with every write it makes
    as leader, so the store can refuse a write from a holder whose lease has passed on.
    """

    key: str
    """The lease's key."""

    owner: str
    """The owner string this term acquired under: the step's ``owner`` plus this term's nonce."""

    token: int | None
    """The lock's fencing token for this term, stable for its whole life. ``None`` when the
    backend does not issue tokens."""

    ended: asyncio.Event = attrs.field(factory=asyncio.Event, init=False)
    """Set when the term ends, by the step or by a :meth:`live` check past the soft deadline;
    wait on it. The term's state is the step's own, so a body that sets it signals only its own
    waiters: the term goes on."""

    reason: TermEnd | None = attrs.field(default=None, init=False)
    """Why the term ended; ``None`` while it is live."""

    _owner_of: Callable[[str], Awaitable[str | None]] | None = attrs.field(
        default=None,
        alias="owner_of",
        repr=False,
    )
    """Reads the lease's current owner; set when the spec asks to ``verify``."""

    _soft: float = attrs.field(default=math.inf, alias="soft", repr=False)
    """The soft deadline on forze's monotonic clock, set by the step at the acquire and at every
    successful renewal; a term built by hand has none."""

    # ....................... #

    def live(self) -> bool:
        """Whether the term goes on: the step has not ended it, and its soft deadline has not
        passed on forze's monotonic clock. No I/O; call it on the step's event loop.

        The clock half holds for a process that was paused: on resume, the body's next check
        finds the deadline passed before the step's own timer has run, and ends the term as
        ``expiring``.
        """

        if self.reason is None and monotonic() >= self._soft:
            self._end("expiring")

        return self.reason is None

    # ....................... #

    async def held(self) -> bool:
        """Whether the term is live and, when the spec sets ``verify``, the backend still names
        this term as the lease's owner.

        The read costs one round trip; use it before a unit that is expensive or cannot be
        undone. A failed read raises.
        """

        if not self.live():
            return False

        if self._owner_of is None:
            return True

        current = await self._owner_of(self.key)

        return self.live() and current == self.owner

    # ....................... #

    def _end(self, reason: TermEnd) -> None:
        if self.reason is not None:
            return

        self.reason = reason
        self.ended.set()


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class _StepState:
    """What outlives one startup of a step: what it reports to the metrics, and a body it
    abandoned, which no later startup in the process may lead beside."""

    key: str
    holding: bool = False
    terms_ended: dict[str, int] = attrs.field(factory=dict)
    abandoned: asyncio.Future[TermEnd] | None = None

    # ....................... #

    def ended(self, reason: TermEnd) -> None:
        self.terms_ended[reason] = self.terms_ended.get(reason, 0) + 1


_LIVE_STATES: Final[weakref.WeakSet[_StepState]] = weakref.WeakSet()
"""Every live step's state, read by :func:`instrument_leadership` at collection time."""

_LIVE_STATES_LOCK: Final[threading.Lock] = threading.Lock()
"""Guards the registry: a step built on one thread must not change it while a metrics reader
on another is iterating it."""


def _new_state(startup: _LeadershipStartup) -> _StepState:
    state = _StepState(key=startup.spec.key)

    with _LIVE_STATES_LOCK:
        _LIVE_STATES.add(state)

    return state


def _live_states() -> list[_StepState]:
    with _LIVE_STATES_LOCK:
        return list(_LIVE_STATES)


# ....................... #


def instrument_leadership(*, meter: Meter | None = None) -> None:
    """Export every leadership step's state as OpenTelemetry metrics.

    - ``forze.leadership.held`` (observable gauge): ``1`` while this process holds the lease,
      labelled ``forze.leadership.key``.
    - ``forze.leadership.terms_ended`` (observable counter): terms ended, labelled
      ``forze.leadership.key`` and ``forze.leadership.reason``.

    Emits via the global OTel meter unless *meter* is supplied. Call once at assembly time,
    alongside the other ``instrument_*`` calls.
    """

    from opentelemetry import metrics
    from opentelemetry.metrics import Observation

    meter = meter or metrics.get_meter("forze")

    def _held(_options: CallbackOptions) -> Iterable[Observation]:
        totals: dict[str, int] = {}

        for state in _live_states():
            totals[state.key] = totals.get(state.key, 0) + int(state.holding)

        for key, value in totals.items():
            yield Observation(value, {"forze.leadership.key": key})

    def _ended(_options: CallbackOptions) -> Iterable[Observation]:
        totals: dict[tuple[str, str], int] = {}

        for state in _live_states():
            # A copy: the step's loop may add a reason while a reader thread collects.
            for reason, count in dict(state.terms_ended).items():
                totals[state.key, reason] = totals.get((state.key, reason), 0) + count

        for (key, reason), value in totals.items():
            yield Observation(
                value,
                {"forze.leadership.key": key, "forze.leadership.reason": reason},
            )

    meter.create_observable_gauge(
        LEADERSHIP_HELD_GAUGE,
        callbacks=[_held],
        unit="1",
        description="Whether this process holds the leadership lease (0 or 1).",
    )
    meter.create_observable_counter(
        LEADERSHIP_TERMS_ENDED_COUNTER,
        callbacks=[_ended],
        unit="1",
        description="Leadership terms ended, by reason.",
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class _Campaign:
    """One startup's campaign: its ports and context, and what it remembers between ticks."""

    spec: LeadershipSpec
    owner: str
    lead: Callable[[ExecutionContext, Term], Awaitable[None]]
    may_campaign: Callable[[ExecutionContext], Awaitable[bool]] | None
    handoff: Handoff
    prefer: Callable[[ExecutionContext], Awaitable[bool]] | None
    fence_floor: Callable[[ExecutionContext], Awaitable[int]] | None
    claim: Callable[[ExecutionContext, Term], Awaitable[bool]] | None
    ctx: ExecutionContext
    cmd: DistributedLockCommandPort
    query: DistributedLockQueryPort | None
    control: BackgroundLoopControl
    state: _StepState

    # ....................... #

    candidate: str | None = None
    """The owner string the next term acquires under; minted when needed, kept by the term
    that acquires with it. Attempts answered ``None`` never held the lease, so they reuse it."""

    want_owner: str | None = None
    """The string this replica holds the want-lock under, while it asks for the lease."""

    missed: int = 0
    """Consecutive campaigns this replica missed while holding the want-lock."""

    ask_after: float = -math.inf
    """When an asker that gave up may ask again: holders yield to any asker, so one that cannot
    acquire would otherwise take the unit from each of them at every renewal."""

    free_since: float | None = None
    """When this replica first saw the lease free, over its latest run of ticks that deferred
    to an asker; any other tick starts the count again."""

    stragglers: set[asyncio.Task[Any]] = attrs.field(factory=set)
    """Acquires the step stopped waiting for, and releases it does not wait on, settling in the
    background; a stop waits for them up to ``release_timeout``."""

    # ....................... #

    @property
    def want_key(self) -> str:
        return f"{self.spec.key}{_WANT_SUFFIX}"

    @property
    def stop(self) -> asyncio.Event:
        event = self.control.event

        if event is None:  # pragma: no cover - the startup arms it before the loop runs
            raise exc.internal("Leadership campaign started without a stop signal")

        return event

    # ....................... #

    async def run(self) -> None:
        """Campaign until stopped. A body's error reaches the supervisor after its release."""

        error: Exception | None = None

        while not self.stop.is_set():
            error = await self._tick()

            if error is not None:
                break

            if await self.control.sleep_or_stop(self.spec.campaign_every.total_seconds()):
                break

        await self._retire()

        if error is not None:
            raise error

    # ....................... #

    async def _tick(self) -> Exception | None:
        if self.state.abandoned is not None and not self.state.abandoned.done():
            return None

        try:
            if not await self._allowed():
                return None

            await self._advance()

        except Exception as error:
            return self._failed(error)

        try:
            acquired = await self._acquire()

        except _Unanswered as error:
            # An asker whose acquires hang holds a want-lock that looks fresh each time it asks;
            # giving up at once keeps two yields to it at least a ttl apart.
            self._warn("Leadership campaign for %s failed; retrying at the next tick", error)
            await self._give_up()
            return None

        except Exception as error:
            terminal = self._failed(error)

            if terminal is None:
                await self._missed()

            return terminal

        self.missed = 0  # an answered acquire ends a run of failed ones

        if acquired is None:
            return None

        return await self._hold(*acquired)

    # ....................... #

    async def _allowed(self) -> bool:
        free_since, self.free_since = self.free_since, None

        # The app's own gate: a refusal, or a failure to answer, sits the campaign out.
        if self.may_campaign is not None and not await self._call(self.may_campaign(self.ctx)):
            await self._drop_want()
            return False

        if self.handoff == "none" or self.prefer is None:
            return True

        try:
            return await self._handoff(free_since)

        except Exception as error:
            if self._terminal(error) is not None:
                raise

            # Handoff is a courtesy, never a guard: a replica that cannot read or keep it
            # campaigns as if it were off, so a free lease is never left unled on its account.
            self._warn("Leadership handoff for %s failed; campaigning without it", error)
            self.free_since = None
            await self._drop_want()
            return True

    # ....................... #

    async def _handoff(self, free_since: float | None) -> bool:
        if self.prefer is None:  # pragma: no cover - required with handoff
            return True

        if await self._call(self.prefer(self.ctx)) and monotonic() >= self.ask_after:
            await self._ask()

        else:
            await self._drop_want()

        return self.want_owner is not None or not await self._deferring(free_since)

    # ....................... #

    async def _ask(self) -> None:
        candidate = self._candidate()

        if self.want_owner is not None and self.want_owner != candidate:
            # The want-lock rides the string the next term acquires under; a retired string
            # gives it up and asks again under the new one.
            await self._release(self.want_key, self.want_owner)
            self.want_owner = None

        if self.want_owner is not None and await self._call(
            self.cmd.reset(self.want_key, self.want_owner)
        ):
            return

        acquired = await self._take(self.want_key, timeout=self.spec.campaign_every)
        self.want_owner = acquired.owner if acquired is not None else None

    # ....................... #

    async def _deferring(self, free_since: float | None) -> bool:
        if self.query is None:  # pragma: no cover - resolved whenever handoff is on
            return False

        if await self._call(self.query.get_owner(self.want_key)) is None:
            return False

        if await self._call(self.query.is_locked(self.spec.key)):
            return True

        now = monotonic()
        self.free_since = now if free_since is None else free_since

        # Seen free for three intervals: stop deferring, so an asker that cannot take the lease
        # never leaves the fleet unled for more than about four.
        return now - self.free_since < _DEFER_INTERVALS * self.spec.campaign_every.total_seconds()

    # ....................... #

    async def _missed(self) -> None:
        # Only failed lease acquires count, and only in a row. One answered ``None`` met a
        # holder, which yields at its next renewal or prefers the unit and never will.
        if self.want_owner is None:
            return

        self.missed += 1

        if self.missed >= _ASK_ATTEMPTS:
            await self._give_up()

    # ....................... #

    async def _give_up(self) -> None:
        """Release the want-lock, and do not ask again for a ttl."""

        if self.want_owner is None:
            return

        await self._drop_want()
        self.ask_after = monotonic() + self.spec.lock.ttl.total_seconds()

    # ....................... #

    async def _drop_want(self) -> None:
        owner, self.want_owner, self.missed = self.want_owner, None, 0

        if owner is not None:
            await self._release(self.want_key, owner)

    # ....................... #

    def _candidate(self) -> str:
        if self.candidate is None:
            self.candidate = f"{self.owner}:{current_entropy_source().randbits(64):016x}"

        return self.candidate

    # ....................... #

    async def _advance(self) -> None:
        """With ``fence_floor``, move the counter past the store's fence while the lease is free.

        Only then: a held lease's next token comes after its release, and the floor is read
        again before that. With the counter intact the advance changes nothing.
        """

        if self.fence_floor is None or self.query is None:
            return

        try:
            if await self._call(self.query.is_locked(self.spec.key)):
                return

            floor = await self._call(self.fence_floor(self.ctx))
            # Required on the spec, so resolution already refused a backend without it; the
            # accessor's stand-in never matches a protocol check, hence a cast and not a probe.
            advancing = cast(FenceAdvancing, self.cmd)
            await self._call(advancing.advance_fence(self.spec.key, past=floor))

        except Exception as error:
            if self._terminal(error) is not None:
                raise

            # Acquiring without the advance is safe: a token below the store's fence is
            # refused by the claim and by the fenced writes, and the next campaign tries again.
            self._warn("Leadership fence advance for %s failed; campaigning without it", error)

    # ....................... #

    async def _acquire(self) -> tuple[AcquiredLock, float] | None:
        sent = monotonic()
        acquired = await self._take(
            self.spec.key,
            timeout=timedelta(seconds=self._soft(sent) - sent),
        )

        return None if acquired is None else (acquired, sent)

    # ....................... #

    async def _take(self, key: str, *, timeout: timedelta) -> AcquiredLock | None:
        """Acquire *key* under the candidate string, and never cancel the request.

        A request on the wire may land however its caller ends. One the step stopped waiting
        for, or whose wait was cancelled, is released under its own string when it lands; one
        that raised may have landed before its answer was lost, and is released at once. Either
        way the string is retired: no term used it.
        """

        owner = self._candidate()
        request = asyncio.ensure_future(self.cmd.acquire(key, owner))

        try:
            await self._until({request}, timeout=timeout.total_seconds())

        except BaseException:
            self._settle_late(request, key, owner)
            raise

        if not request.done():
            self._settle_late(request, key, owner)
            self.candidate = None

            if self.stop.is_set():
                return None

            raise _Unanswered(f"Leadership acquire of {key} was not answered in time")

        try:
            acquired = request.result()

        except Exception:
            await self._release(key, owner)
            self.candidate = None
            raise

        if acquired is not None and self.stop.is_set():
            await self._release(key, owner)
            return None

        return acquired

    # ....................... #

    def _settle_late(
        self,
        request: asyncio.Future[AcquiredLock | None],
        key: str,
        owner: str,
    ) -> None:
        async def settle() -> None:
            try:
                landed = await request is not None

            except Exception:
                landed = True  # it may have taken the lock before its answer was lost

            if landed:
                logger.info(
                    "Leadership acquire of %s answered after the step stopped waiting; "
                    "releasing it",
                    key,
                )
                await self._release(key, owner)

        self._beside(settle())

    def _beside(self, work: Awaitable[Any]) -> None:
        task = asyncio.ensure_future(work)
        self.stragglers.add(task)
        task.add_done_callback(self.stragglers.discard)

    # ....................... #

    async def _call[T](self, call: Awaitable[T]) -> T:
        """A campaign read or one of the app's callbacks, bounded by a campaign interval and by
        a stop request; one that overruns is cancelled."""

        task = asyncio.ensure_future(call)

        try:
            await self._until({task}, timeout=self.spec.campaign_every.total_seconds())

        finally:
            # Overran, or the campaign itself is being cancelled: a read or a callback is safe
            # to cancel, unlike an acquire, and must not run on past a forced stop.
            if not task.done():
                task.cancel()
                task.add_done_callback(_retrieve)

        if not task.done():
            raise TimeoutError(f"Leadership campaign call for {self.spec.key} overran")

        return task.result()

    # ....................... #

    def _failed(self, error: Exception) -> Exception | None:
        """Log a failed tick; the error to stop campaigning on, if it is one."""

        terminal = self._terminal(error)

        if terminal is None:
            self._warn("Leadership campaign for %s failed; retrying at the next tick", error)

        elif terminal is not error:
            logger.critical(
                "Leadership for %s stops campaigning: the lock refuses its fencing counter for "
                "good (%s), and no retry can change that",
                self.spec.key,
                error,
            )

        return terminal

    def _terminal(self, error: Exception) -> Exception | None:
        """The error to stop campaigning on, or ``None`` for one worth retrying.

        A ``configuration`` error, and the two fencing refusals no retry can clear — a counter
        at its ceiling, a floor the lock cannot advance past — which the supervisor is handed
        as ``configuration`` so it stops instead of restarting.
        """

        if is_terminal_crash(error):
            return error

        if isinstance(error, CoreException) and error.code in _PERMANENT_CODES:
            terminal = exc.configuration(
                f"Leadership for {self.spec.key} cannot campaign: {error.summary}",
                code=error.code,
                details={"key": self.spec.key},
            )
            terminal.__cause__ = error
            return terminal

        return None

    def _warn(self, message: str, error: Exception) -> None:
        if not self.stop.is_set():
            logger.warning(message, self.spec.key, exc_info=error)

    # ....................... #

    async def _release(self, key: str, owner: str) -> bool:
        try:
            return await asyncio.wait_for(
                self.cmd.release(key, owner),
                timeout=self.spec.release_timeout.total_seconds(),
            )

        except Exception as error:
            logger.warning(
                "Leadership release of %s failed; it lapses at its ttl",
                key,
                error=str(error),
            )
            return False

    # ....................... #

    def _hard(self, sent: float) -> float:
        return sent + (self.spec.lock.ttl - self.spec.margin).total_seconds()

    def _soft(self, sent: float) -> float:
        return self._hard(sent) - self.spec.yield_grace.total_seconds()

    # ....................... #

    async def _until(
        self,
        waits: Iterable[asyncio.Future[Any]],
        *,
        timeout: float,
        watch_stop: bool = True,
    ) -> None:
        """Wait for the first of *waits* (and a stop request), or *timeout*; cancels nothing."""

        pending: set[asyncio.Future[Any]] = set(waits)
        stop = asyncio.ensure_future(self.stop.wait()) if watch_stop else None

        if stop is not None:
            pending.add(stop)

        try:
            await asyncio.wait(
                pending,
                timeout=max(0.0, timeout),
                return_when=asyncio.FIRST_COMPLETED,
            )

        finally:
            if stop is not None:
                stop.cancel()

    # ....................... #

    async def _hold(self, acquired: AcquiredLock, sent: float) -> Exception | None:
        """Run one term: the body in a task, renewed until it is done, then released."""

        self.candidate = None
        self.free_since = None

        if self.want_owner is not None:
            # Released beside the term rather than before it: a stop landing during the release
            # would otherwise cost one more release timeout than the stop budget allows.
            owner, self.want_owner, self.missed = self.want_owner, None, 0
            self._beside(self._release(self.want_key, owner))

        term = Term(
            key=self.spec.key,
            owner=acquired.owner,
            token=acquired.token,
            owner_of=(
                self.query.get_owner if self.spec.verify and self.query is not None else None
            ),
            soft=self._soft(sent),
        )
        self.state.holding = True
        logger.info(
            "Leadership term for %s started",
            self.spec.key,
            owner=term.owner,
            fence=term.token,  # a key named *token* is scrubbed from logs
        )

        body = asyncio.ensure_future(self._body(term))

        try:
            lost = await self._supervise(term, body, sent)

            if not body.done():
                body.cancel()
                await self._until(
                    {body},
                    timeout=self.spec.release_timeout.total_seconds(),
                    watch_stop=False,
                )

            raised: BaseException | None = None
            outcome: TermEnd = "returned"

            if body.done() and not body.cancelled():
                raised = body.exception()
                outcome = "raised" if raised is not None else body.result()

            term._end(outcome)

            error = raised if term.reason == "raised" and isinstance(raised, Exception) else None

            if raised is not None and error is None:
                logger.error(
                    "Leadership body for %s raised after its term ended",
                    self.spec.key,
                    exc_info=raised,
                )

            if body.done() and not lost:
                await self._release(self.spec.key, term.owner)

            return error

        except BaseException:
            # Cancelled from outside, past the stop budget: the body cannot be confirmed done,
            # so the lease is left to lapse rather than released under it.
            body.cancel()
            term._end("stopped")
            raise

        finally:
            if not body.done():
                self.state.abandoned = body
                logger.error(
                    "Leadership body for %s is still running after its cancellation; leaving "
                    "the lease to lapse at its ttl",
                    self.spec.key,
                )

            self.state.holding = False
            self.state.ended(term.reason or "stopped")
            logger.info(
                "Leadership term for %s ended",
                self.spec.key,
                owner=term.owner,
                fence=term.token,  # a key named *token* is scrubbed from logs
                reason=term.reason,
            )

    # ....................... #

    async def _body(self, term: Term) -> TermEnd:
        if self.claim is not None and not await self.claim(self.ctx, term):
            return "unclaimed"

        await self.lead(self.ctx, term)

        return "returned"

    # ....................... #

    async def _supervise(  # skipcq: PY-R1000
        self,
        term: Term,
        body: asyncio.Future[TermEnd],
        sent: float,
    ) -> bool:
        """Renew until the body is done or must be cancelled now.

        :returns: ``True`` when a renewal answered that the lease is gone.
        """

        renew_every = self.spec.renew_interval.total_seconds()
        grace = self.spec.yield_grace.total_seconds()
        # The latest a body may be cancelled: one that finishes within release_timeout of its
        # cancellation is then done by the hard deadline.
        unwind = self.spec.release_timeout.total_seconds()

        hard = self._hard(sent)
        next_renewal = sent + renew_every
        renewal: asyncio.Task[bool | None] | None = None
        renewal_sent = sent
        check: asyncio.Task[bool] | None = None
        grace_end: float | None = None

        try:
            while not body.done():
                now = monotonic()

                if renewal is not None and renewal.done():
                    renewed = renewal.result()
                    renewal = None

                    if renewed is False:
                        term._end("lost")
                        logger.warning(
                            "Leadership lease for %s is gone; cancelling the body",
                            self.spec.key,
                            owner=term.owner,
                        )
                        return True

                    if renewed:
                        hard = self._hard(renewal_sent)
                        term._soft = self._soft(renewal_sent)

                        # Asked apart from the renewal, so a slow check never holds back the
                        # deadlines a successful reset moved.
                        if self.handoff == "on_request" and term.live() and check is None:
                            check = asyncio.ensure_future(self._check(term))

                if check is not None and check.done():
                    wanted = check.result()
                    check = None

                    if wanted and term.live():
                        term._end("yielded")
                        grace_end = min(now + grace, hard - unwind)

                if term.live() and self.stop.is_set():
                    term._end("stopped")
                    grace_end = min(now + grace, hard - unwind)

                if not term.live() and grace_end is None:
                    # Ended by the clock: in the check above, or in the body's own check when
                    # the process resumed from a pause before this loop woke.
                    grace_end = hard - unwind

                # Read once: the clock may yet end the term in this pass, and the next pass then
                # gives it its grace.
                live = grace_end is None

                if grace_end is not None and now >= grace_end:
                    return False

                if renewal is None and now >= next_renewal:
                    bound = (term._soft if live else hard) - now

                    if bound > 0:
                        renewal_sent = now
                        renewal = asyncio.ensure_future(self._renew(term, bound))

                    next_renewal = now + renew_every

                wakes = [term._soft if live else grace_end]

                if renewal is None:
                    wakes.append(next_renewal)

                waits: set[asyncio.Future[Any]] = {body}

                if renewal is not None:
                    waits.add(renewal)

                if check is not None:
                    waits.add(check)

                await self._until(
                    waits,
                    timeout=min(t for t in wakes if t is not None) - monotonic(),
                    watch_stop=live,
                )

            return False

        finally:
            for task in (renewal, check):
                if task is not None:
                    task.cancel()

    # ....................... #

    async def _renew(self, term: Term, bound: float) -> bool | None:
        """Reset the lease, bounded; ``None`` when the answer is unknown."""

        try:
            return await asyncio.wait_for(self.cmd.reset(self.spec.key, term.owner), bound)

        except Exception as error:
            logger.warning(
                "Leadership renewal of %s failed; its deadlines stay where they were",
                self.spec.key,
                error=repr(error),
            )
            return None

    # ....................... #

    async def _check(self, term: Term) -> bool:
        """Whether another replica asks and this one does not prefer the unit, bounded by a
        campaign interval; a check that fails or overruns keeps the term."""

        try:
            return await asyncio.wait_for(
                self._wanted_by_another(term),
                self.spec.campaign_every.total_seconds(),
            )

        except Exception as error:
            logger.warning(
                "Leadership handoff check for %s failed; holding on",
                self.spec.key,
                error=repr(error),
            )
            return False

    # ....................... #

    async def _wanted_by_another(self, term: Term) -> bool:
        if self.query is None or self.prefer is None:  # pragma: no cover - set with handoff
            return False

        asker = await self.query.get_owner(self.want_key)

        if asker is None or asker == term.owner:
            return False

        # Only to an asker that renewed within its last two ticks: a dead one's want-lock lives
        # on for its ttl, and a holder yielding to it would leave the unit unled at every renewal.
        left = await self.query.get_ttl(self.want_key)
        fresh = self.spec.lock.ttl - 2 * self.spec.campaign_every

        return left is not None and left > fresh and not await self.prefer(self.ctx)

    # ....................... #

    async def _retire(self) -> None:
        await self._drop_want()

        if self.stragglers:
            await asyncio.wait(
                set(self.stragglers),
                timeout=self.spec.release_timeout.total_seconds(),
            )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class _LeadershipStartup(LifecycleHook):
    """Start the campaign loop under supervision, and register it to be stopped."""

    spec: LeadershipSpec
    owner: str
    lead: Callable[[ExecutionContext, Term], Awaitable[None]]
    may_campaign: Callable[[ExecutionContext], Awaitable[bool]] | None
    handoff: Handoff
    prefer: Callable[[ExecutionContext], Awaitable[bool]] | None
    fence_floor: Callable[[ExecutionContext], Awaitable[int]] | None
    claim: Callable[[ExecutionContext, Term], Awaitable[bool]] | None

    # ....................... #

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(
            lambda self: BackgroundLoopControl(
                name=f"leadership:{self.spec.key}",
                stop_grace=self.spec.yield_grace + 3 * self.spec.release_timeout + _STOP_SLACK,
            ),
            takes_self=True,
        ),
        init=False,
    )
    """Stop signal and bounded teardown. The budget covers a term's grace and three steps
    bounded by ``release_timeout``: the body's unwind, the release, and the release of a
    want-lock or of an acquire that landed late."""

    state: _StepState = attrs.field(
        default=attrs.Factory(_new_state, takes_self=True),
        init=False,
    )

    # ....................... #

    @property
    def loop_name(self) -> str:
        """Satisfies ``DrainableLoop``."""

        return self.control.loop_name

    # ....................... #

    async def stop(self, *, deadline: float) -> bool:
        """End the term as ``stopped``, let the body finish, release, and return. Idempotent."""

        return await self.control.stop(deadline=deadline)

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        if self.control.running:
            logger.warning(
                "Leadership step for %s already running; ignoring duplicate startup",
                self.spec.key,
            )
            return

        # Resolved from the live context, so a spec that requires fencing fails startup on a
        # backend without tokens instead of failing inside the loop.
        cmd = ctx.dlock.command(self.spec.lock)
        # Every replica campaigns from startup with no tenant bound; a tenant-scoped lock
        # would refuse every campaign.
        require_tenant_global(cmd, what=f"Leadership for {self.spec.key!r}")
        query = (
            ctx.dlock.query(self.spec.lock)
            if self.spec.verify or self.handoff == "on_request" or self.fence_floor is not None
            else None
        )

        stop = self.control.arm()
        campaign = _Campaign(
            spec=self.spec,
            owner=self.owner,
            lead=self.lead,
            may_campaign=self.may_campaign,
            handoff=self.handoff,
            prefer=self.prefer,
            fence_floor=self.fence_floor,
            claim=self.claim,
            ctx=ctx,
            cmd=cmd,
            query=query,
            control=self.control,
            state=self.state,
        )

        self.control.task = asyncio.create_task(
            run_supervised(campaign.run, stop=stop, name=self.control.loop_name),
            name=self.control.loop_name,
        )
        ctx.drainables.register(self)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _LeadershipShutdown(LifecycleHook):
    """Stop the campaign loop.

    Normally a no-op — the runtime stops every registered loop before teardown begins. This is
    the fallback for a hand-driven lifecycle; ``stop`` is idempotent.
    """

    startup: _LeadershipStartup

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        grace = self.startup.control.stop_grace.total_seconds()
        await self.startup.stop(deadline=clock.time() + grace)


# ....................... #


def leadership_lifecycle_step(
    spec: LeadershipSpec,
    *,
    owner: str,
    lead: Callable[[ExecutionContext, Term], Awaitable[None]],
    may_campaign: Callable[[ExecutionContext], Awaitable[bool]] | None = None,
    handoff: Handoff = "none",
    prefer: Callable[[ExecutionContext], Awaitable[bool]] | None = None,
    fence_floor: Callable[[ExecutionContext], Awaitable[int]] | None = None,
    claim: Callable[[ExecutionContext, Term], Awaitable[bool]] | None = None,
    step_id: StrKey | None = None,
) -> LifecycleStep:
    """Build a step that runs *lead* on one replica at a time, for as long as it holds the lease.

    Every replica campaigns every ``spec.campaign_every``. The one that acquires the lease runs
    ``lead(ctx, term)`` in a task and renews the lease every ``spec.renew_interval``. Both of a
    term's deadlines are measured from the moment the latest successful renewal (or the
    acquire) was *sent*, so a slow answer shortens the term and never lengthens it:

    - the **hard** deadline, ``ttl - margin`` after that moment, by which the lease may be
      gone;
    - the **soft** deadline, ``yield_grace`` before it, by which the body is told.

    A body still running when its grace ends is cancelled, at the latest ``release_timeout``
    before the hard deadline, so one that finishes within ``release_timeout`` of its
    cancellation is done by the hard deadline. A renewal answered ``False`` ends the term as
    ``lost`` and cancels the body at once. A
    renewal that fails or times out leaves the deadlines where they were. The lease is released
    only once the body is done; a cancelled body that does not finish within
    ``release_timeout`` keeps it until it lapses at its ttl, so no successor starts before
    then, and this replica starts no new term while that body runs.

    A responsive leader whose body finishes within ``release_timeout`` of being cancelled runs
    only while it holds the lease, as long as the lock backend's clock does not jump forward by
    more than ``margin``. A body that checks ``term.live()`` between units also stops at its
    first check after a pause or a blocked loop that carried it past the soft deadline, because
    the check compares that deadline with the clock. The unit a pause interrupts, a body that ignores its term, and a backend
    that lost its data are covered only by fencing: pass ``term.token`` with every write and
    have the store refuse a lower token.

    The step's startup runs on every replica and writes nothing shared, so it is marked only
    ``requires_long_running``: accepted under ``FLEET`` without a singleton guard, refused under
    ``SERVERLESS``.

    :param spec: The lease and the timing of its terms.
    :param owner: This replica's identity; each term appends its own nonce to it.
    :param lead: The body, run once per term.
    :param may_campaign: Consulted before each campaign; ``False`` sits the campaign out and
        never takes the want-lock.
    :param handoff: ``"on_request"`` lets a replica that prefers the unit ask the holder to
        yield it, through a second lock on ``{key}:want``.
    :param prefer: Whether this replica prefers the unit; required with handoff. A holder that
        prefers it never yields.
    :param fence_floor: Reads the highest fence the store holds for this unit. While the
        lease is free, the step moves the lock's fencing counter past it before acquiring, so
        after the lock backend loses its data the next term's token is above the store's
        fence. Requires ``spec.lock.requires_fence_advance``.
    :param claim: Claims the term's fencing token in the store before *lead* runs; ``False``
        ends the term as ``unclaimed``. Requires a lock spec that requires fencing tokens
        (``requires_fencing_token`` or ``requires_fence_advance``).
    :param step_id: The lifecycle step id; defaults to ``leadership:<key>``.
    :raises CoreException: ``configuration``, for handoff without *prefer*, *fence_floor* on
        a lock that does not require the advance, or *claim* on one that does not require
        fencing tokens. A backend without a required capability fails at startup, and so
        does a lock route that is not tenant-global (``tenant_global_required``): every
        replica campaigns with no tenant bound.
    """

    if not owner:
        raise exc.configuration("Leadership owner must not be empty")

    if handoff not in ("none", "on_request"):
        raise exc.configuration(f"Unknown leadership handoff {handoff!r}")

    if handoff == "on_request" and prefer is None:
        raise exc.configuration("Leadership handoff on request needs `prefer`")

    if fence_floor is not None and not spec.lock.requires_fence_advance:
        raise exc.configuration(
            "Leadership fence_floor needs a lock that can advance its fencing counter: set "
            "requires_fence_advance on the lock spec",
            code="leadership.fence_floor_without_advance",
        )

    if claim is not None and not (
        spec.lock.requires_fencing_token or spec.lock.requires_fence_advance
    ):
        raise exc.configuration(
            "Leadership claim needs a fencing token to claim: set requires_fencing_token on "
            "the lock spec",
            code="leadership.claim_without_fencing",
        )

    startup = _LeadershipStartup(
        spec=spec,
        owner=owner,
        lead=lead,
        may_campaign=may_campaign,
        handoff=handoff,
        prefer=prefer,
        fence_floor=fence_floor,
        claim=claim,
    )

    return LifecycleStep(
        id=step_id if step_id is not None else f"leadership:{spec.key}",
        startup=startup,
        shutdown=_LeadershipShutdown(startup=startup),
        requires_long_running=True,
    )
