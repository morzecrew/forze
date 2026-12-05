"""Background purges of expired authn challenges and sessions."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from functools import partial
from typing import Any, Final, final

import attrs

from forze.application.contracts.authn import SessionPurgeDepKey, SessionPurgeDepPort
from forze.application.contracts.deps import DepKey
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.tenancy import require_tenant_global
from forze.application.execution import ExecutionContext
from forze.application.execution.background import (
    DEFAULT_STOP_GRACE_SECONDS,
    BackgroundLoopControl,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import StrKey, current_entropy_source, utcnow
from forze_identity.authn._logger import logger

from ..adapters._utils import purge_expired
from ..application.specs import challenge_spec, session_spec

# ....................... #

_LOCKED_CODE: Final = "core.crypto.locked"

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class _PurgeStartup(LifecycleHook):
    """Delete the rows of one spec *retention* past their expiry, on an interval, until the
    runtime drains."""

    spec: DocumentSpec[Any, Any, Any, Any]
    """Spec whose rows are deleted by their ``expires_at``."""

    name: str
    """Loop name."""

    label: str
    """What runs, for logs and errors."""

    retention: timedelta
    """How long a row outlives its expiry."""

    elsewhere: DepKey[SessionPurgeDepPort] | None = None
    """Key of a purge for rows kept outside the spec's documents, also run when registered."""

    interval: timedelta
    jitter: float
    limit: int
    max_batches_per_tick: int

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(
            lambda self: BackgroundLoopControl(name=self.name),
            takes_self=True,
        ),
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
        # Each store's purge, resolved inside its own handling so one failing store, even at
        # resolution, leaves the other purged this tick.
        stores: list[Callable[[], Callable[..., Awaitable[int]]]] = [
            lambda: partial(purge_expired, ctx.doc.query(self.spec), ctx.doc.command(self.spec))
        ]

        if (key := self.elsewhere) is not None and ctx.deps.exists(key):
            stores.append(lambda: ctx.deps.provide(key)(ctx).purge_expired_sessions)

        purged = 0

        for store in stores:
            try:
                purge = store()

                for _ in range(self.max_batches_per_tick):
                    deleted = await purge(limit=self.limit, before=utcnow() - self.retention)
                    purged += deleted

                    if deleted < self.limit:
                        break

            except CoreException as error:
                # The loop stops on it, as wiring a later tick cannot fix.
                if error.kind is ExceptionKind.CONFIGURATION:
                    raise

                # Locked keys are how a lockable store starts, until the operator unlocks.
                if error.code == _LOCKED_CODE:
                    logger.debug("%s skipped: keys locked", self.label)
                    continue

                logger.exception("%s failed", self.label)

            except Exception:
                logger.exception("%s failed", self.label)

        if purged:
            logger.info("%s deleted expired rows", self.label, purged=purged)

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        if self.control.running:
            logger.warning("%s already running; ignoring duplicate startup", self.label)
            return

        # Resolved now, so a missing or tenant-scoped route fails startup rather than each tick.
        require_tenant_global(ctx.doc.query(self.spec), what=self.label)
        require_tenant_global(ctx.doc.command(self.spec), what=self.label)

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
                            "%s hit a configuration error; loop stopped — "
                            "fix the wiring and restart",
                            self.label,
                        )
                        return

                    logger.exception("%s failed", self.label)

                except Exception:
                    logger.exception("%s failed", self.label)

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

    return _purge_step(
        spec=challenge_spec,
        name="authn_challenge_purge",
        label="Authn challenge purge",
        retention=timedelta(0),
        interval=interval,
        jitter=jitter,
        limit=limit,
        max_batches_per_tick=max_batches_per_tick,
        step_id=step_id,
    )


# ....................... #


def authn_session_purge_lifecycle_step(
    *,
    retention: timedelta = timedelta(days=30),
    interval: timedelta = timedelta(minutes=10),
    jitter: float = 0.2,
    limit: int = 500,
    max_batches_per_tick: int = 10,
    step_id: StrKey = "authn_session_purge",
) -> LifecycleStep:
    """Delete ``authn_token_sessions`` rows *retention* after their expiry, on an interval.

    Each refresh adds a session row, and nothing else deletes one. A row is kept past its
    expiry because a rotated refresh token presented again is caught as reuse, and revokes its
    family, only while its row exists. So a replay is caught until the token's refresh
    lifetime plus *retention* have passed since it was issued (37 days with the default 7-day
    lifetime). Once the next tick after that deletes the row, the token is refused as an
    invalid refresh token, revoking nothing. Every row waits the same *retention*, whether it
    was rotated, revoked or left to expire. A lifecycle that keeps its sessions elsewhere, such
    as the mock's stand-in, is purged by the same rule through
    :data:`~forze.application.contracts.authn.SessionPurgeDepKey` when it registers one.

    Ticks run as :func:`authn_challenge_purge_lifecycle_step`'s do, once for each store (the
    documents, then the one registered under the key): up to *limit* rows a batch, until a
    batch comes back short or *max_batches_per_tick* have run, then *interval* with
    multiplicative *jitter*. A store that fails is logged and leaves the other purged; one whose
    keys are locked (``core.crypto.locked``) is skipped until they are unlocked. Run it
    unwrapped on every replica. The session route must not be tenant-scoped; a missing or
    tenant-scoped route fails startup, and a configuration error stops the loop.

    :param retention: How long a row outlives its expiry.
    :param interval: Time between ticks.
    :param jitter: Multiplicative jitter on *interval*, in ``[0, 1)``.
    :param limit: Rows deleted per batch.
    :param max_batches_per_tick: Batches one tick runs at most for each store.
    :param step_id: Lifecycle step id.
    :returns: The lifecycle step.
    :raises CoreException: ``configuration`` for a non-positive *retention* or *interval*, a
        *jitter* outside ``[0, 1)``, or a *limit* or *max_batches_per_tick* below 1.
    """

    if retention <= timedelta(0):
        # At zero an expired rotated row goes at once, and its replay stops being reuse.
        raise exc.configuration(
            "Authn session purge retention must be positive: a rotated refresh token is "
            "caught as reuse only while its row is kept"
        )

    return _purge_step(
        spec=session_spec,
        name="authn_session_purge",
        label="Authn session purge",
        retention=retention,
        elsewhere=SessionPurgeDepKey,
        interval=interval,
        jitter=jitter,
        limit=limit,
        max_batches_per_tick=max_batches_per_tick,
        step_id=step_id,
    )


# ....................... #


def _purge_step(
    *,
    spec: DocumentSpec[Any, Any, Any, Any],
    name: str,
    label: str,
    retention: timedelta,
    interval: timedelta,
    jitter: float,
    limit: int,
    max_batches_per_tick: int,
    step_id: StrKey,
    elsewhere: DepKey[SessionPurgeDepPort] | None = None,
) -> LifecycleStep:
    if interval <= timedelta(0):
        raise exc.configuration(f"{label} interval must be positive")

    if not 0.0 <= jitter < 1.0:
        raise exc.configuration("Jitter must be in [0, 1)")

    if limit < 1 or max_batches_per_tick < 1:
        raise exc.configuration(f"{label} limit and batches must be >= 1")

    startup = _PurgeStartup(
        spec=spec,
        name=name,
        label=label,
        retention=retention,
        elsewhere=elsewhere,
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
