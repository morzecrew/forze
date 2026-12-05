"""Scheduled purge of lapsed SQLite counters.

Each write deletes up to :data:`~forze_sqlite.adapters.counters.SWEEP_BATCH` lapsed counters of
its own spec, so a spec no longer written keeps its lapsed rows. This step calls
:meth:`~forze_sqlite.adapters.counters.SqliteCounter.purge_expired` on an interval, which
deletes those of every spec in the store.
"""

import asyncio
from collections.abc import Sequence
from datetime import timedelta
from typing import Final, cast, final

import attrs

from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.deps import backend_of
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.execution import ExecutionContext
from forze.application.execution.background import (
    DEFAULT_STOP_GRACE_SECONDS,
    BackgroundLoopControl,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.logging import Logger
from forze.base.primitives import StrKey

from ..adapters.counters import SqliteCounter
from .deps.module import SQLITE_CLIENT_CAPABILITY

# ----------------------- #

_logger = Logger("sqlite.counters")

_LOCKED_CODE: Final = "core.crypto.locked"

# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _CounterPurgeStartup(LifecycleHook):
    """Periodically delete the lapsed counters of each store the specs are routed to."""

    specs: Sequence[CounterSpec]
    interval: timedelta

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(lambda: BackgroundLoopControl(name="sqlite_counter_purge")),
        init=False,
    )
    """Stop signal and bounded teardown, shared with every other background loop."""

    # ....................... #

    @property
    def task(self) -> asyncio.Task[None] | None:
        """The running loop, if any."""

        return self.control.task

    # ....................... #

    @property
    def loop_name(self) -> str:
        """Satisfies ``DrainableLoop``."""

        return self.control.loop_name

    # ....................... #

    async def stop(self, *, deadline: float) -> bool:
        """Stop the loop between ticks. Idempotent: a purge cut short is finished by the next."""

        return await self.control.stop(deadline=deadline)

    # ....................... #

    def _purgers(self, ctx: ExecutionContext) -> dict[str, SqliteCounter]:
        """One admin port per counters file, keyed by its path: a purge covers every spec in
        its file, so specs sharing a store share one purge."""

        purgers: dict[str, SqliteCounter] = {}

        for spec in self.specs:
            admin = ctx.counter.admin(spec)
            backend = backend_of(admin)

            if not isinstance(backend, SqliteCounter):
                raise exc.configuration(
                    f"Counter route {str(spec.name)!r} is not a SQLite counter, so the SQLite "
                    "counter purge cannot purge it",
                    details={"route": str(spec.name)},
                )

            # Called through the resolved port, so its tracing and policy wrappers still apply.
            purgers.setdefault(str(backend.file.path), cast(SqliteCounter, admin))

        return purgers

    # ....................... #

    async def _purge_tick(self, purgers: dict[str, SqliteCounter]) -> None:
        # One deps module holds one store, so there is a single file unless wired by hand.
        for store, purger in purgers.items():
            try:
                purged = await purger.purge_expired()

            except CoreException as error:
                # Locked keys are how a lockable store starts, until the operator unlocks.
                if error.code != _LOCKED_CODE:
                    raise

                _logger.debug("SQLite counter purge skipped: keys locked", store=store)
                continue

            if purged:
                _logger.info("SQLite counter purge", store=store, purged=purged)

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        # A misrouted spec is refused here, not on the first tick of a loop nobody watches.
        purgers = self._purgers(ctx)

        if self.control.running:
            _logger.warning("SQLite counter purge already running; ignoring duplicate startup")
            return

        self.control.arm()

        async def _loop() -> None:
            while True:
                try:
                    await self._purge_tick(purgers)
                except asyncio.CancelledError:
                    raise
                except CoreException as error:
                    if error.kind is ExceptionKind.CONFIGURATION:
                        _logger.exception(
                            "SQLite counter purge hit a configuration error; "
                            "loop stopped — fix the wiring and restart"
                        )
                        return

                    _logger.exception("SQLite counter purge failed")
                except Exception:
                    _logger.exception("SQLite counter purge failed")

                if await self.control.sleep_or_stop(self.interval.total_seconds()):
                    return

        self.control.task = asyncio.create_task(_loop(), name=self.control.loop_name)
        ctx.drainables.register(self)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _CounterPurgeShutdown(LifecycleHook):
    """Stop the purge loop (fallback for a hand-driven lifecycle; idempotent)."""

    startup: _CounterPurgeStartup

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


def sqlite_counter_purge_lifecycle_step(
    *,
    specs: Sequence[CounterSpec],
    interval: timedelta = timedelta(minutes=10),
    step_id: StrKey = "sqlite_counter_purge",
) -> LifecycleStep:
    """Periodically delete the lapsed counters of SQLite stores.

    Each tick calls :meth:`~forze_sqlite.adapters.counters.SqliteCounter.purge_expired` once
    per store the routes in *specs* are wired to. A purge deletes the lapsed counters of every
    spec in the store, so one route per store is enough. A lapsed counter already reads as
    absent, so the purge reclaims space and changes no answer. A tick that finds the keys
    locked skips the store until a later tick; any other failure is logged, and the next tick
    runs on time. Requires :data:`~forze_sqlite.execution.SQLITE_CLIENT_CAPABILITY`, so it
    runs after :func:`~forze_sqlite.execution.sqlite_lifecycle_step` and stops before the
    client closes.

    :param specs: Counter routes whose stores to purge; each must be wired to a SQLite counter
        (``SqliteDepsModule(counters=...)``), or startup fails with ``configuration``.
    :param interval: Time between purges.
    :param step_id: Unique step id.
    :returns: A lifecycle step that needs a long-running process.
    :raises CoreException: ``configuration`` for no *specs* or a non-positive *interval*.
    """

    if not specs:
        raise exc.configuration("SQLite counter purge needs at least one counter spec")

    if interval.total_seconds() <= 0:
        raise exc.configuration("Counter purge interval must be positive")

    startup = _CounterPurgeStartup(specs=tuple(specs), interval=interval)

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=_CounterPurgeShutdown(startup=startup),
        requires=(SQLITE_CLIENT_CAPABILITY,),
        requires_long_running=True,
    )
