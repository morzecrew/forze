"""Per-source limit on failed credential checks, over the counter contract.

A *source* is a client address grouped by prefix: IPv4 by :attr:`SourceLimitConfig.ipv4_prefix`
(one address by default) and IPv6 by :attr:`SourceLimitConfig.ipv6_prefix` (a /64 by default),
after an IPv4-mapped address is unmapped. Unmapping comes first because every mapped address
shares ``::/64``: grouping them directly would count every IPv4 client of a dual-stack socket
as one source.

**Reservation.** :meth:`SourceLimiter.attempt` increments the source's fixed-window bucket
*before* the check runs and refuses the attempt (``throttled``, code ``source_limited``) when
that increment goes past the threshold. A failed credential and a refusal keep the unit; a
success and an error give it back, on the same bucket even after the window rolled over. The
count is therefore failures, refusals and checks in flight, so no number of concurrent requests
from one source gets more than ``threshold`` failed checks a window, on one process or, over a
shared counter, across a fleet. A success never resets a source: returning a reservation is not
a reset.

**Keying.** Counter suffix = ``authn_source:{digest}:{window_bucket}``, where ``digest`` is
SHA-256 over ``"lockout-source:" + network``. Like the login digest it is a pseudonym, not a
secret: the IPv4 space can be enumerated.

**Stores.** Over a counter route the limiter is exact across a fleet. Without one it runs over
a private in-process counter bounded to :attr:`SourceLimitConfig.max_sources` sources, which a
fleet keeps once per replica. The in-process counter is never registered as a counter backend:
it forgets, by design.
"""

import asyncio
import hashlib
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network, ip_network
from typing import TYPE_CHECKING, Final, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnEventEmitter,
    AuthnEventKind,
    SourceAttempt,
    SourceLimitPort,
)
from forze.application.contracts.counter import (
    COUNTER_MAX_TTL,
    CounterCapabilities,
    CounterPort,
    CounterSpec,
    validate_counter_ttl,
)
from forze.application.contracts.deps import backend_of
from forze.base.exceptions import CoreException, exc
from forze.base.logging import Logger
from forze.base.primitives import BoundedLruMap, StrKey, utcnow

from .lockout import LOCKOUT_TTL_SKEW, LockoutConfig, LoginLockoutGuard, write_counter_key

if TYPE_CHECKING:
    from forze.application.execution import ExecutionContext

# ----------------------- #

SOURCE_LIMITED_MSG: Final = "Too many attempts"
"""Uniform message raised for a source over its limit."""

SOURCE_LIMITED_CODE: Final = "source_limited"
"""Machine-readable code on the ``throttled`` (HTTP 429) source-limit error."""

_FAMILIAR_PREFIX: Final = "authn_familiar"

_logger = Logger("integrations.authn.source_limit")

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SourceLimitConfig:
    """Per-source limit on failed credential checks.

    With a :class:`LockoutConfig` wired beside it, the first-factor lockout also changes for a
    call with a client address: it counts per (login, source), the login alone counts on
    :attr:`login_backstop`, and a source the account completed a login from within
    :attr:`familiar_for` skips the backstop check.
    """

    threshold: int = attrs.field(default=20)
    """Failed checks allowed per source per window; four lockouts' worth, for shared addresses."""

    window: timedelta = attrs.field(default=timedelta(minutes=15))
    """Fixed counting window; a refused source is admitted again when the window rolls over."""

    ipv4_prefix: int = attrs.field(default=32)
    """Prefix an IPv4 source is grouped by, 8 to 32."""

    ipv6_prefix: int = attrs.field(default=64)
    """Prefix an IPv6 source is grouped by, 32 to 128."""

    max_sources: int = attrs.field(default=65_536)
    """Sources the in-process store keeps; the least recently used is dropped past it."""

    login_backstop: LockoutConfig = attrs.field(factory=lambda: LockoutConfig(threshold=20))
    """Lockout on the login alone, over every source, that bounds a guesser holding many."""

    familiar_for: timedelta = attrs.field(default=timedelta(days=30))
    """How long a completed login keeps its (login, source) pair familiar; each completed login
    from the pair starts it again. Under a multi-factor policy the step completing the login
    marks it."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.threshold < 1:
            raise exc.configuration("SourceLimitConfig.threshold must be >= 1")

        # Keys live their duration + LOCKOUT_TTL_SKEW, which the counter refuses past its cap.
        longest = COUNTER_MAX_TTL - LOCKOUT_TTL_SKEW

        for name, value in (("window", self.window), ("familiar_for", self.familiar_for)):
            if not timedelta(0) < value <= longest:
                raise exc.configuration(
                    f"SourceLimitConfig.{name} must be positive and at most {longest!r}"
                )

        if not 8 <= self.ipv4_prefix <= 32:
            raise exc.configuration("SourceLimitConfig.ipv4_prefix must be between 8 and 32")

        if not 32 <= self.ipv6_prefix <= 128:
            raise exc.configuration("SourceLimitConfig.ipv6_prefix must be between 32 and 128")

        if self.max_sources < 1:
            raise exc.configuration("SourceLimitConfig.max_sources must be >= 1")


# ....................... #


def _unmapped(address: IPv4Address | IPv6Address) -> IPv4Address | IPv6Address:
    """*address* with an IPv4 mapping unwrapped and a zone id dropped."""

    if isinstance(address, IPv4Address):
        return address

    if address.ipv4_mapped is not None:
        return address.ipv4_mapped

    return IPv6Address(int(address)) if address.scope_id else address


# ....................... #


def pair_lockout_key(key: str, source: str) -> str:
    """The lockout key a first factor counts on for one (*key*, *source*) pair."""

    return hashlib.sha256(f"lockout-pair:{key}:{source}".encode()).hexdigest()


def backstop_lockout_key(key: str) -> str:
    """The lockout key a first factor's login counts on over every source."""

    return hashlib.sha256(f"lockout-backstop:{key}".encode()).hexdigest()


async def is_familiar(counter: CounterPort, pair: str) -> bool:
    """Whether a login completed from *pair* within its familiar window (a read; creates
    nothing)."""

    until = await counter.incr(0, suffix=f"{_FAMILIAR_PREFIX}:{pair}")

    return until > int(utcnow().timestamp())


async def mark_familiar(counter: CounterPort, pair: str, familiar_for: timedelta) -> None:
    """Mark *pair* familiar for *familiar_for*, starting the window again.

    The mark holds the instant it lapses, in epoch seconds, so it lapses on a counter that
    cannot expire keys too; the ``ttl`` only reclaims its storage.
    """

    until = int((utcnow() + familiar_for).timestamp())
    await write_counter_key(
        counter, counter.reset, until, f"{_FAMILIAR_PREFIX}:{pair}", familiar_for
    )


# ....................... #


@attrs.define(slots=True)
class _Attempt:
    """The handle :meth:`SourceLimiter.attempt` yields."""

    failed: bool = False

    def fail(self) -> None:
        self.failed = True


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SourceLimiter(SourceLimitPort):
    """Fixed-window limit on failed credential checks per source, reserved before each check.

    Time reads :func:`~forze.base.primitives.utcnow`, so a bound time source drives the window.
    """

    counter: CounterPort
    """Counter the source buckets live in: a shared route, or the private in-process store."""

    config: SourceLimitConfig = attrs.field(factory=SourceLimitConfig)
    """Limit policy."""

    # ....................... #

    def source(self, address: IPv4Address | IPv6Address) -> str:
        """The pseudonymous digest of *address*'s source."""

        address = _unmapped(address)
        prefix = (
            self.config.ipv4_prefix if isinstance(address, IPv4Address) else self.config.ipv6_prefix
        )
        network: IPv4Network | IPv6Network = ip_network((address, prefix), strict=False)

        return hashlib.sha256(f"lockout-source:{network}".encode()).hexdigest()

    # ....................... #

    def _window_seconds(self) -> float:
        return self.config.window.total_seconds()

    def _bucket(self) -> int:
        return int(utcnow().timestamp() // self._window_seconds())

    def _suffix(self, source: str, bucket: int) -> str:
        return f"authn_source:{source}:{bucket}"

    def _ttl(self) -> timedelta:
        return self.config.window + LOCKOUT_TTL_SKEW

    # ....................... #

    @asynccontextmanager
    async def attempt(
        self, address: IPv4Address | IPv6Address | None
    ) -> AsyncIterator[SourceAttempt]:
        attempt = _Attempt()

        if address is None:
            yield attempt
            return

        bucket = self._bucket()
        suffix = self._suffix(self.source(address), bucket)
        # A counter error here propagates: the check fails closed, as the lockout does.
        reserved = await write_counter_key(self.counter, self.counter.incr, 1, suffix, self._ttl())

        if reserved > self.config.threshold:
            # The unit is kept, so a refusal counts against the window like a failure: the
            # source is at its limit already. Returning it would leave a return in flight that
            # lands on the new count when an operator clears the source, and frees a failed
            # attempt there.
            raise exc.throttled(
                SOURCE_LIMITED_MSG,
                code=SOURCE_LIMITED_CODE,
                details={
                    "retry_at": datetime.fromtimestamp(
                        (bucket + 1) * self._window_seconds(), tz=UTC
                    )
                },
            )

        try:
            yield attempt

        finally:
            # The bucket the reservation went into, even if the window has rolled over since:
            # decrementing the new one would hand out a free attempt.
            if not attempt.failed:
                await self._give_back(suffix)

    # ....................... #

    async def _give_back(self, suffix: str) -> None:
        """Return one reserved unit; an error is logged, never raised over the check's outcome.

        A cancellation is logged and propagates, since a swallowed cancellation would let the
        task run on as if never cancelled. Either way the source loses one unit until its
        window ends.
        """

        try:
            await write_counter_key(self.counter, self.counter.decr, 1, suffix, self._ttl())

        except Exception as error:
            _logger.warning(
                "Source limit could not return a reservation; the source loses one attempt "
                "until its window ends",
                reason=str(error),
            )

        except asyncio.CancelledError:
            _logger.warning(
                "Source limit reservation return was cancelled; the source loses one attempt "
                "until its window ends",
            )
            raise

    # ....................... #

    async def forget(self, address: IPv4Address | IPv6Address) -> None:
        await write_counter_key(
            self.counter,
            self.counter.reset,
            0,
            self._suffix(self.source(address), self._bucket()),
            self._ttl(),
        )


# ....................... #


@asynccontextmanager
async def source_attempt(
    limit: SourceLimiter | None,
    client_address: Callable[[], IPv4Address | IPv6Address | None],
    events: AuthnEventEmitter | None = None,
    *,
    principal_id: UUID | None = None,
    login_digest: str | None = None,
    details: Mapping[str, str] | None = None,
) -> AsyncIterator[SourceAttempt]:
    """Run one credential check under *limit*, for the address *client_address* reads.

    Enter it before the check's lockout gate, so a source over its limit reads no account
    counter, and call ``fail()`` where the check counts a failure on the lockout. A refusal
    raises ``source_limited`` and emits ``SOURCE_LIMITED`` with *principal_id*, *login_digest*
    and *details*, plus ``details["source"]``, the first 16 hex characters of the source's
    digest. Without *limit* the address is not read, nothing is reserved or emitted, and
    ``fail()`` does nothing: the check runs as without a source limit.
    """

    if limit is None:
        yield _Attempt()
        return

    address = client_address()

    async with AsyncExitStack() as stack:
        try:
            attempt = await stack.enter_async_context(limit.attempt(address))

        except CoreException as error:
            if error.code == SOURCE_LIMITED_CODE and address is not None and events is not None:
                await events.emit(
                    AuthnEventKind.SOURCE_LIMITED,
                    principal_id=principal_id,
                    login_digest=login_digest,
                    details={**(details or {}), "source": limit.source(address)[:16]},
                )

            raise

        yield attempt


# ....................... #


def backstop_guard(lockout: LoginLockoutGuard, limit: SourceLimiter) -> LoginLockoutGuard:
    """*lockout* over *limit*'s ``login_backstop``: the guard a :func:`backstop_lockout_key`
    counts with."""

    return attrs.evolve(lockout, config=limit.config.login_backstop)


def login_backstops(
    lockout: LoginLockoutGuard | None,
    limit: SourceLimiter | None,
    client_address: Callable[[], IPv4Address | IPv6Address | None],
    digests: Iterable[str],
) -> list[tuple[LoginLockoutGuard, str]]:
    """The backstop key of each login of *digests*, with the guard it counts with, for a
    password check outside a login, such as a re-check: the only key a login from this call
    counts the login alone on, so the check adds no guesses beyond logging in.

    Empty unless *lockout* and *limit* are set and the call has a client address, which is
    read only then; the check counts on the bare *digests* under *lockout* instead, as without
    a source limit. A check never resets a backstop, as a login never does.
    """

    keys = list(digests)

    if not keys or lockout is None or limit is None or client_address() is None:
        return []

    guard = backstop_guard(lockout, limit)

    return [(guard, backstop_lockout_key(key)) for key in keys]


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _InProcessCounter(CounterPort):
    """A bounded in-memory counter for the source limit of one process.

    The counter contract's ttl rules over a :class:`~forze.base.primitives.BoundedLruMap`
    holding ``(value, expiry instant)`` per suffix, expiring on
    :func:`~forze.base.primitives.utcnow`. Eviction is plain LRU: a source still sending is
    touched by every attempt, and a key from an earlier window is older than any key touched in
    this one. Unlike a counter backend it never goes below zero and a ``decr`` creates nothing,
    so the give-back of a count evicted while its check was in flight lands nowhere, unless the
    source has a new entry by then: that entry loses one unit, as after a ``forget``. Single
    event loop, no awaits inside a verb.
    """

    max_entries: int

    _entries: BoundedLruMap[str | None, tuple[int, float | None]] = attrs.field(
        init=False,
        default=attrs.Factory(lambda self: BoundedLruMap(self.max_entries), takes_self=True),
    )

    # ....................... #

    def capabilities(self) -> CounterCapabilities:
        return CounterCapabilities(expiry=True)

    # ....................... #

    def _live(self, suffix: str | None) -> tuple[int, float | None] | None:
        entry = self._entries.get(suffix)

        if entry is not None and entry[1] is not None and entry[1] <= utcnow().timestamp():
            del self._entries[suffix]
            return None

        return entry

    # ....................... #

    async def incr(
        self,
        by: int = 1,
        *,
        suffix: str | None = None,
        ttl: timedelta | None = None,
    ) -> int:
        validate_counter_ttl(ttl)
        entry = self._live(suffix)

        if by == 0:
            return entry[0] if entry is not None else 0

        if entry is None:
            entry = (0, (utcnow() + ttl).timestamp() if ttl is not None else None)

        self._entries[suffix] = (entry[0] + by, entry[1])

        return entry[0] + by

    # ....................... #

    async def incr_batch(
        self,
        size: int = 2,
        *,
        suffix: str | None = None,
        ttl: timedelta | None = None,
    ) -> list[int]:
        if size < 1:
            raise exc.precondition("Batch size must be at least 1")

        last = await self.incr(size, suffix=suffix, ttl=ttl)

        return list(range(last - size + 1, last + 1))

    # ....................... #

    async def decr(
        self,
        by: int = 1,
        *,
        suffix: str | None = None,
        ttl: timedelta | None = None,
    ) -> int:
        validate_counter_ttl(ttl)
        entry = self._live(suffix)

        if entry is None:
            return 0

        value = max(entry[0] - by, 0)

        # An entry back at zero holds nothing; dropping it keeps given-back attempts from
        # evicting the sources that failed.
        if value == 0:
            del self._entries[suffix]

        else:
            self._entries[suffix] = (value, entry[1])

        return value

    # ....................... #

    async def reset(
        self,
        value: int = 1,
        *,
        suffix: str | None = None,
        ttl: timedelta | None = None,
    ) -> int:
        validate_counter_ttl(ttl)
        self._entries[suffix] = (value, (utcnow() + ttl).timestamp() if ttl is not None else None)

        return value


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ConfigurableSourceLimit:
    """Build the deployment's :class:`SourceLimiter` (the ``SourceLimitDepKey`` factory).

    A deps module builds one when it is constructed and hands that one to every route's
    factory and to the dep key, so the budget is shared by every route and the application's
    own checks, and the in-process store survives ports that are not cached. Build one
    yourself and pass it to several authn modules as their ``source_limit`` to share its
    budget across them.
    """

    config: SourceLimitConfig
    """Limit policy."""

    counter_route: StrKey | None = attrs.field(default=None)
    """Counter route of the shared store; ``None`` keeps sources in this process."""

    _memory: _InProcessCounter = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(
            lambda self: _InProcessCounter(max_entries=self.config.max_sources), takes_self=True
        ),
    )

    # ....................... #

    def __call__(self, ctx: "ExecutionContext") -> SourceLimiter:
        if self.counter_route is None:
            return SourceLimiter(counter=self._memory, config=self.config)

        counter = ctx.counter(CounterSpec(name=self.counter_route))

        # A tenant-aware route would split a source's budget per tenant, and an anonymous
        # login has no tenant to give it.
        if getattr(backend_of(counter), "tenant_aware", False):
            raise exc.configuration(
                f"The source limit counter route {self.counter_route!r} is tenant-aware: a "
                "source's budget belongs to no tenant, and a login is checked before one is "
                "bound. Give the source limit a route that is not tenant-aware.",
                code="source_limit_route_tenant_aware",
            )

        return SourceLimiter(counter=counter, config=self.config)
