"""Background purge of expired authn challenges."""

import asyncio
from datetime import timedelta
from typing import final

import attrs

from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.tenancy import require_tenant_global
from forze.application.execution import ExecutionContext
from forze.application.execution.background import (
    DEFAULT_STOP_GRACE_SECONDS,
    BackgroundLoopControl,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import StrKey, current_entropy_source
from forze_identity.authn._logger import logger

from ..adapters.challenge_store import purge_expired_challenges
from ..application.specs import challenge_spec

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class _PurgeStartup(LifecycleHook):
    """Delete expired challenges on an interval until the runtime drains."""

    interval: timedelta
    jitter: float
    limit: int
    max_batches_per_tick: int

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(lambda: BackgroundLoopControl(name="authn_challenge_purge")),
        init=False,
    )

    # ....................... #

    @property
    def task(self) -> asyncio.Task[None] | None:
        """The running loop, if any."""

        return self.control.task

    @property
    def loop_name(self) -> str:
        """Satisfies ``DrainableLoop``."""

        return self.control.loop_name

    async def stop(self, *, deadline: float) -> bool:
        """Stop between ticks. Idempotent; a delete cut short is finished by a later tick."""

        return await self.control.stop(deadline=deadline)

    # ....................... #

    async def _tick(self, ctx: ExecutionContext) -> None:
        qry, cmd = ctx.doc.query(challenge_spec), ctx.doc.command(challenge_spec)
        purged = 0

        for _ in range(self.max_batches_per_tick):
            deleted = await purge_expired_challenges(qry, cmd, limit=self.limit)
            purged += deleted

            if deleted < self.limit:
                break

        if purged:
            logger.info("Purged expired authn challenges", purged=purged)

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        if self.control.running:
            logger.warning("Authn challenge purge already running; ignoring duplicate startup")
            return

        # Resolved now, so a missing or tenant-scoped route fails startup rather than each tick.
        require_tenant_global(ctx.doc.query(challenge_spec), what="Authn challenge purge")
        require_tenant_global(ctx.doc.command(challenge_spec), what="Authn challenge purge")

        self.control.arm()

        async def _loop() -> None:
            while True:
                try:
                    await self._tick(ctx)

                except asyncio.CancelledError:
                    raise

                except CoreException as error:
                    if error.kind is ExceptionKind.CONFIGURATION:
                        logger.exception(
                            "Authn challenge purge hit a configuration error; loop stopped — "
                            "fix the wiring and restart"
                        )
                        return

                    logger.exception("Authn challenge purge failed")

                except Exception:
                    logger.exception("Authn challenge purge failed")

                # Concurrent purges are safe (one finding its rows gone ends its tick); jitter
                # only spreads them.
                if await self.control.sleep_or_stop(
                    self.interval.total_seconds()
                    * (
                        1.0
                        + current_entropy_source().as_random().uniform(-self.jitter, self.jitter)
                    )
                ):
                    return

        try:
            self.control.task = asyncio.create_task(_loop(), name=self.control.loop_name)
            ctx.drainables.register(self)

        except BaseException:
            task = self.control.task

            if task is not None:
                task.cancel()

            self.control.task = None
            self.control.event = None
            raise


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _PurgeShutdown(LifecycleHook):
    """Stop the purge loop (fallback for a hand-driven lifecycle; idempotent)."""

    startup: _PurgeStartup

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


def authn_challenge_purge_lifecycle_step(
    *,
    interval: timedelta = timedelta(minutes=10),
    jitter: float = 0.2,
    limit: int = 500,
    max_batches_per_tick: int = 10,
    step_id: StrKey = "authn_challenge_purge",
) -> LifecycleStep:
    """Delete ``authn_challenges`` rows past their expiry, on an interval.

    Pending enrolments and other challenges are refused once expired, but their rows stay
    until this step deletes them. Each tick deletes up to *limit* rows at a time, until a
    batch comes back short or *max_batches_per_tick* have run, then sleeps *interval* with
    multiplicative *jitter*. A purge that finds another took its rows ends its tick, so run it
    unwrapped on every replica.
    The challenge route must not be tenant-scoped; a missing or tenant-scoped route fails
    startup, and a configuration error stops the loop.

    :param interval: Time between ticks.
    :param jitter: Multiplicative jitter on *interval*, in ``[0, 1)``.
    :param limit: Rows deleted per batch.
    :param max_batches_per_tick: Batches one tick runs at most.
    :param step_id: Lifecycle step id.
    :returns: The lifecycle step.
    :raises CoreException: ``configuration`` for a non-positive *interval*, a *jitter* outside
        ``[0, 1)``, or a *limit* or *max_batches_per_tick* below 1.
    """

    if interval <= timedelta(0):
        raise exc.configuration("Authn challenge purge interval must be positive")

    if not 0.0 <= jitter < 1.0:
        raise exc.configuration("Jitter must be in [0, 1)")

    if limit < 1 or max_batches_per_tick < 1:
        raise exc.configuration("Authn challenge purge limit and batches must be >= 1")

    startup = _PurgeStartup(
        interval=interval,
        jitter=jitter,
        limit=limit,
        max_batches_per_tick=max_batches_per_tick,
    )

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=_PurgeShutdown(startup=startup),
        requires_long_running=True,
    )
