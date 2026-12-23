"""Per-scope registry of detached-background-work owners, cancelled at shutdown.

Some ports spawn detached tasks that outlive the operation that started them — the
document read-through cache's probabilistic early refresh is the motivating case: a hit
elected for refresh fetches and re-warms in a background task after the request commits.
Those tasks hold references to the same clients (cache, read gateway) that lifecycle
teardown closes, so on shutdown they must be cancelled *before* the close, or they run on
against closing resources.

The owner (e.g. a ``DocumentCache``) registers itself here at construction; the runtime
closes the registry after draining in-flight operations and before lifecycle teardown. The
registry holds owners weakly, so a transient owner with no live background work is collected
normally — one whose task is still running is kept alive by that task and so is still
closed.
"""

import asyncio
import weakref
from collections.abc import Callable
from typing import Any, Final, Protocol, TypeVar, cast, final, runtime_checkable

import attrs

from forze.application._logger import logger

# ----------------------- #

T = TypeVar("T")

_EVICTION_DRAIN_CANCEL_GRACE_SECONDS: Final[float] = 1.0
"""Unwind window after the eviction drain bound before a stalled drain call is abandoned."""


@runtime_checkable
class SupportsAsyncClose(Protocol):
    """An owner of detached background work that can be cancelled/released at shutdown."""

    async def aclose(self) -> None:
        """Cancel in-flight background work and release held subscriptions (idempotent)."""
        ...  # pragma: no cover


# ....................... #


@runtime_checkable
class SupportsEvictionDrain(Protocol):
    """An owner whose committed-write evictions must finish before backing-client teardown."""

    async def drain_evictions(self, *, timeout: float) -> bool:
        """Wait at most *timeout* seconds for pending evictions; True when none remain."""
        ...  # pragma: no cover


# ....................... #


@final
@attrs.define(slots=True)
class BackgroundOwners:
    """Weak registry of :class:`SupportsAsyncClose` owners, closed once at shutdown."""

    _owners: "weakref.WeakSet[SupportsAsyncClose]" = attrs.field(
        factory=weakref.WeakSet,
        init=False,
        repr=False,
    )

    _shared: dict[str, Any] = attrs.field(
        factory=dict,
        init=False,
        repr=False,
    )
    """Scope-lifetime shared values (e.g. a document spec's queued-fill registry)."""

    # ....................... #

    def register(self, owner: SupportsAsyncClose) -> None:
        """Register *owner* to be closed at runtime shutdown (idempotent per instance)."""

        self._owners.add(owner)

    # ....................... #

    def shared(self, key: str, factory: Callable[[], T]) -> T:
        """Return the scope-lifetime value stored under *key*, creating it once with *factory*.

        Values live exactly as long as this registry (one per execution scope), so ports
        of one spec can coordinate without any process-global state leaking across
        runtimes.
        """

        if key not in self._shared:
            self._shared[key] = factory()

        return cast(T, self._shared[key])

    # ....................... #

    async def close(self, *, grace: float, eviction_drain_timeout: float = 0.0) -> int:
        """Close every registered owner concurrently, bounded overall by *grace* seconds.

        Each :meth:`SupportsAsyncClose.aclose` cancels its detached tasks and releases its
        subscriptions; failures are isolated (one owner never blocks another) and the whole
        pass is bounded so a wedged ``aclose`` cannot hang shutdown. Returns the number of
        owners closed.

        After the grace/cancel pass, owners implementing :class:`SupportsEvictionDrain`
        (e.g. a document cache with committed-write evictions) get at most
        *eviction_drain_timeout* extra seconds to finish those evictions before the
        caller tears down their backing clients. The extra wait is bounded and shared by
        all such owners, with one unwind window after it for a drain call that ignores
        its timeout; expiry cancels what remains and logs it.
        """

        owners = list(self._owners)

        if not owners:
            return 0

        tasks = [asyncio.ensure_future(owner.aclose()) for owner in owners]

        loop = asyncio.get_running_loop()
        deadline = loop.time() + grace

        try:
            async with asyncio.timeout_at(deadline):
                await asyncio.gather(*tasks, return_exceptions=True)

        except TimeoutError:
            # The grace elapsed: cancel any aclose still running and let it unwind (a
            # transaction rollback, a bg-task cancel) within whatever remains of the *same*
            # overall deadline — never a second grace window. A full-grace timeout leaves
            # only a scheduling slot, so a well-behaved owner that unwinds in one step
            # finishes before teardown while a wedged one is abandoned.
            for task in tasks:
                task.cancel()

            await asyncio.wait(tasks, timeout=max(0.0, deadline - loop.time()))

            logger.warning(
                "Background-owner shutdown exceeded %.1fs; cancelled remaining owners",
                grace,
            )

        # Failures are isolated, but must not vanish: log each one against its owner so a
        # broken aclose is diagnosable, not silently swallowed (cancelled / wedged skipped).
        for owner, task in zip(owners, tasks, strict=True):
            if not task.done() or task.cancelled():
                continue

            error = task.exception()

            if error is not None:
                logger.error(
                    "Background owner %s failed to close at shutdown",
                    type(owner).__name__,
                    exc_info=error,
                )

        drainers = [owner for owner in owners if isinstance(owner, SupportsEvictionDrain)]

        if drainers and eviction_drain_timeout > 0.0:
            loop = asyncio.get_running_loop()
            deadline = (
                loop.time() + eviction_drain_timeout + _EVICTION_DRAIN_CANCEL_GRACE_SECONDS
            )
            drain_tasks = [
                asyncio.ensure_future(
                    cast(SupportsEvictionDrain, owner).drain_evictions(
                        timeout=eviction_drain_timeout
                    )
                )
                for owner in drainers
            ]

            try:
                async with asyncio.timeout_at(deadline):
                    results: list[Any] = await asyncio.gather(
                        *drain_tasks, return_exceptions=True
                    )

            except TimeoutError:
                for task in drain_tasks:
                    task.cancel()

                await asyncio.wait(
                    drain_tasks,
                    timeout=max(0.0, deadline - loop.time()),
                )

                logger.error(
                    "Eviction drain exceeded %.1fs; cancelled remaining drain calls",
                    eviction_drain_timeout,
                )
                results = [
                    task.exception() if task.done() and not task.cancelled() else None
                    for task in drain_tasks
                ]

            for owner, result in zip(drainers, results, strict=True):
                if isinstance(result, BaseException):
                    logger.error(
                        "Background owner %s failed to drain evictions at shutdown",
                        type(owner).__name__,
                        exc_info=result,
                    )

        return len(owners)
