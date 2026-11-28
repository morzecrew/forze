"""Lifecycle helpers: background loops that recover, schedule and purge durable runs."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence, Set
from contextlib import suppress
from datetime import timedelta
from typing import Any, Final, final
from uuid import UUID

import attrs

from forze.application.contracts.durable.function import (
    PURGEABLE_STATUSES,
    DurableFunctionSpec,
    DurableRunDueAware,
    DurableRunStatus,
    DurableRunWakeSource,
    check_purge,
)
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.tenancy import TenantIdentity, require_tenant_global
from forze.application.execution.background import (
    DEFAULT_STOP_GRACE_SECONDS,
    BackgroundLoopControl,
)
from forze.application.execution.context import ExecutionContext
from forze.base.exceptions import exc
from forze.base.primitives import StrKey, current_entropy_source
from forze_kits.integrations._logger import logger
from forze_kits.integrations._wiring import is_wiring_error

from ._resolve import (
    resolve_durable_run_admin,
    resolve_durable_run_store,
    resolve_durable_schedule_store,
)
from .runner import DurableFunctionRunner
from .scheduler import DurableScheduler

# ----------------------- #

_WAKE_RETRY_FIRST: Final[float] = 1.0
"""Seconds before listening again after a wake source fails, or the interval if shorter;
doubles up to the interval."""

_DUE_FLOOR_SECONDS: Final[float] = 0.01
"""The shortest sleep until a delayed run is due."""


@final
@attrs.define(slots=True, kw_only=True)
class _DurableRecoveryBackgroundStartup(LifecycleHook):
    """Start a background task that periodically recovers abandoned durable runs."""

    runner: DurableFunctionRunner
    """The runner whose registry re-invokes each reclaimed run."""

    interval: timedelta
    """Delay between recovery sweeps."""

    jitter: float
    """Multiplicative sleep jitter in ``[0, 1)`` (desynchronizes N replicas' scanners)."""

    limit: int
    """Runs claimed per sweep batch."""

    max_batches_per_tick: int
    """Safety cap on batches per sweep so a large backlog cannot starve the loop."""

    max_concurrency: int | None
    """Recover a batch's runs concurrently up to this bound (``None`` = sequential)."""

    tenants: Callable[[], Sequence[UUID]] | None = None
    """When set, recover **per tenant** (namespace tier): each sweep binds every assigned
    tenant in turn and recovers its per-tenant table. The shard is frozen at startup. ``None``
    recovers unbound — one pass over a tagged table claims every tenant's runs."""

    queues: frozenset[str] | None = None
    """Claim only runs of the functions registered in these queues (``None`` = any)."""

    functions: frozenset[str] | None = None
    """Claim only runs of these registered functions; exclusive with :attr:`queues`."""

    wake: DurableRunWakeSource | None = None
    """When set, sweep as soon as it hears a run recorded rather than on the next tick."""

    claimable: frozenset[str] | None = attrs.field(default=None, init=False)
    """The function names :attr:`queues` or :attr:`functions` resolved to at startup."""

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(
            lambda self: BackgroundLoopControl(name="durable_recovery"),
            takes_self=True,
        ),
        init=False,
    )
    """Stop signal and bounded teardown, shared with every other background loop."""

    woken: asyncio.Event = attrs.field(factory=asyncio.Event, init=False)
    """Set when :attr:`wake` hears a run this worker claims; cleared before each sweep.
    Created fresh at every startup, like the stop signal."""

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
        """Stop the loop at its next tick boundary. Idempotent.

        A sweep cut mid-claim leaves a run leased to a process that is going away; it is
        recovered by the next one, but only after the lease expires. Stopping between ticks
        costs nothing and hands the work over cleanly.
        """

        return await self.control.stop(deadline=deadline)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.interval.total_seconds() <= 0:
            raise exc.configuration("Interval must be positive")

        if not 0.0 <= self.jitter < 1.0:
            raise exc.configuration("Jitter must be in [0, 1)")

        if self.limit < 1:
            raise exc.configuration("Limit must be >= 1")

        if self.max_batches_per_tick < 1:
            raise exc.configuration("Max batches per tick must be >= 1")

        if self.queues is not None and self.functions is not None:
            raise exc.configuration(
                "Durable recovery selects runs by queues or by functions, not both.",
                code="durable_selector_conflict",
            )

        if self.queues == frozenset() or self.functions == frozenset():
            raise exc.configuration(
                "Durable recovery would select no function; omit the selector to claim all.",
                code="durable_selector_empty",
            )

    # ....................... #

    def _resolve_claimable(self) -> frozenset[str] | None:
        """Resolve the selector against the runner's registry, refusing a name it lacks."""

        registry = self.runner.registry

        if self.queues is not None:
            return registry.functions_in(self.queues)

        if self.functions is not None:
            unregistered = sorted(name for name in self.functions if not registry.registered(name))

            if unregistered:
                raise exc.configuration(
                    f"Durable recovery selects unregistered function(s) {', '.join(unregistered)}.",
                    code="durable_function_unregistered",
                )

        return self.functions

    # ....................... #

    async def _drain(self, ctx: ExecutionContext) -> float | None:
        """Drain abandoned runs (under whatever tenant is bound): recover until a batch
        claims nothing.

        Not until a short batch: a batch executes the runs it claims, and a delayed run that
        comes due meanwhile is not counted by the due time read afterwards, which counts
        only runs not due yet. So each batch that claimed a run is followed by another.

        :returns: when the earliest delayed run this worker claims is due, on the event
            loop's clock, when the store can say (:class:`DurableRunDueAware`); ``None``
            otherwise. An instant rather than a delay, so time spent after it was read,
            draining other tenants, is not slept on top of it.
        """

        for _ in range(self.max_batches_per_tick):
            claimed = await self.runner.recover(
                ctx,
                limit=self.limit,
                max_concurrency=self.max_concurrency,
                functions=self.claimable,
            )

            if claimed == 0:
                break

        store = resolve_durable_run_store(ctx)

        if not isinstance(store, DurableRunDueAware):
            return None

        due = await store.next_due_in(functions=self.claimable)

        if due is None:
            return None

        return asyncio.get_running_loop().time() + due.total_seconds()

    # ....................... #

    async def _recover_tick(
        self,
        ctx: ExecutionContext,
        tenants: Sequence[UUID] | None,
    ) -> tuple[float | None, bool]:
        """Sweep every assigned tenant, or the whole store unbound.

        :returns: when the soonest delayed run of any of them is due, on the event loop's
            clock, or ``None``; and whether any tenant's sweep failed.
        """

        if tenants is None:
            return await self._drain(ctx), False

        soonest: float | None = None
        failed = False

        for tenant in tenants:
            try:
                with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                    due = await self._drain(ctx)

                if due is not None and (soonest is None or due < soonest):
                    soonest = due

            except asyncio.CancelledError:
                raise

            except Exception as error:
                # Wiring is every tenant's; any other error, a configuration one such as
                # this tenant's key state included, must not skip the rest of the shard.
                if is_wiring_error(error):
                    raise

                logger.exception("Durable recovery failed for tenant", tenant=str(tenant))
                failed = True

        return soonest, failed

    # ....................... #

    def _heard(self, name: str | None) -> None:
        """A run was recorded: sweep now, unless it is one this worker never claims."""

        if name is None or self.claimable is None or name in self.claimable:
            self.woken.set()

    # ....................... #

    async def _listen(self, source: DurableRunWakeSource) -> None:
        """Keep listening to *source*, again after a backoff each time it fails.

        While it is down the loop sweeps on its interval, and it misses nothing: a source
        that starts listening again wakes the loop to sweep what it did not hear.
        """

        clock = asyncio.get_running_loop()
        # Never past the interval: the loop sweeps on it while the source is down anyway.
        longest = self.interval.total_seconds()
        first = min(_WAKE_RETRY_FIRST, longest)
        backoff = first

        while True:
            started = clock.time()

            try:
                await source.listen(self._heard)
                logger.warning("Durable wake source stopped listening; listening again")

            except asyncio.CancelledError:
                raise

            except Exception:
                logger.exception(
                    "Durable wake source failed; recovery sweeps on its interval until it is back"
                )

            if clock.time() - started > longest:
                backoff = first

            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, longest)

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        # Freeze the assigned tenant shard at startup (restart to repartition), matching the
        # outbox relay — a broken provider fails startup loudly instead of a silent dead task.
        tenants = list(self.tenants()) if self.tenants is not None else None

        if tenants is None:
            # One unbound sweep: a tenant-scoped store would refuse every one of them.
            require_tenant_global(resolve_durable_run_store(ctx), what="Durable recovery")

        # Resolved here, not at construction: the registry is complete once the app starts.
        self.claimable = self._resolve_claimable()

        if self.claimable is not None:
            logger.info(
                "Durable recovery claims only the selected functions' runs; another worker "
                "must claim the rest",
                functions=sorted(self.claimable),
            )

        async def _sweep() -> None:
            clock = asyncio.get_running_loop()

            while True:
                # Cleared before the sweep, so a run heard during it gets a sweep of its own.
                self.woken.clear()
                due: float | None = None
                failed = False

                try:
                    due, failed = await self._recover_tick(ctx, tenants)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    if is_wiring_error(error):
                        logger.exception(
                            "Durable recovery hit a wiring error; loop stopped — "
                            "fix the wiring and restart"
                        )
                        return

                    logger.exception("Durable recovery sweep failed")
                    failed = True

                # Multiplicative jitter desynchronizes N replicas' scanners so they don't
                # synchronize into a thundering herd against the claim query.
                delay = self.interval.total_seconds() * (
                    1.0 + current_entropy_source().as_random().uniform(-self.jitter, self.jitter)
                )

                if due is not None:
                    # Up when the earliest delayed run is due, floored so a run due in a
                    # microsecond cannot turn the loop into a spin.
                    delay = min(delay, max(due - clock.time(), _DUE_FLOOR_SECONDS))

                # After a failed sweep, one tenant's included, a wake waits out the delay
                # too, so runs recorded while a store is failing cannot drive a retry storm.
                woken = None if self.wake is None or failed else self.woken

                if await self.control.sleep_or_stop(delay, wake=woken):
                    return

        async def _loop() -> None:
            if self.wake is None:
                await _sweep()
                return

            listener = asyncio.create_task(
                self._listen(self.wake), name=f"{self.control.loop_name}:wake"
            )

            try:
                await _sweep()

            finally:
                listener.cancel()

                with suppress(asyncio.CancelledError):
                    await listener

        if self.control.running:
            logger.warning("Durable recovery already running; ignoring duplicate startup")
            return

        self.control.arm()
        self.woken = asyncio.Event()
        self.control.task = asyncio.create_task(_loop(), name=self.control.loop_name)
        ctx.drainables.register(self)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _DurableRecoveryBackgroundShutdown(LifecycleHook):
    """Stop the background durable-recovery loop.

    Normally a no-op — the runtime stops every registered loop before teardown begins. This is
    the fallback for a hand-driven lifecycle; :meth:`stop` is idempotent.
    """

    startup: _DurableRecoveryBackgroundStartup

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


def durable_recovery_background_lifecycle_step(
    *,
    runner: DurableFunctionRunner,
    interval: timedelta = timedelta(seconds=30),
    jitter: float = 0.2,
    limit: int = 10,
    max_batches_per_tick: int = 100,
    max_concurrency: int | None = None,
    tenants: Callable[[], Sequence[UUID]] | None = None,
    queues: Set[str] | None = None,
    functions: Set[str] | None = None,
    wake: DurableRunWakeSource | None = None,
    step_id: StrKey = "durable_recovery",
) -> LifecycleStep:
    """Build a lifecycle step that recovers abandoned durable runs on a background interval.

    Each sweep **drains the backlog**: batches of up to *limit* abandoned runs (a due
    ``PENDING`` run or a ``RUNNING`` run past its lease) are re-claimed and re-invoked until
    a batch claims none, capped at *max_batches_per_tick*; then the task
    sleeps *interval* with multiplicative *jitter*, or less: until the earliest delayed run
    it claims is due, when the store can say (``DurableRunDueAware``, as every self-hosted
    store can).

    *wake* starts a run as soon as it is recorded: the loop listens to the source and
    sweeps when it hears a run of a function it claims. The interval stays the fallback for
    a source that is down; the loop sweeps on it meanwhile and listens again after a
    backoff. A wake claims nothing itself, so a duplicate or late one costs an empty sweep,
    never a second execution. A run's completed steps replay from the
    journal rather than re-running (exactly-once for the recorded result; a body may re-run if
    a worker is reclaimed / crashes before it journals, so keep step bodies idempotent).
    *max_concurrency* bounds how many runs a batch recovers at once (``None`` = sequential).
    A failing sweep is logged and retried next tick. A wiring error, such as no keyring
    wired, stops the loop; one tenant's own configuration error, such as its key's state,
    leaves the rest of the shard running.

    When *tenants* is set the store is **namespace-tier** (per-tenant tables): each sweep
    binds every assigned tenant in turn and recovers its table (shard frozen at startup;
    assign the shard this instance owns and shard across instances to parallelize). Omit it
    for a tagged (shared-table) store — one unbound sweep recovers every tenant's runs and
    the runner re-binds each run's tenant to execute it. Without *tenants*, a tenant-aware
    store, or one on a client routed per tenant, fails startup (``tenant_global_required``).

    *queues* makes this worker claim only runs of the functions registered in those queues
    (``registry.register(..., queue="llm")``; every function is in ``"default"`` unless
    registered elsewhere), so slow functions can run on their own worker without delaying
    the rest: one worker passes ``queues={"llm"}``, another ``queues={"default"}``.
    *functions* names the functions instead. Both are resolved against the runner's registry
    at startup, which fails on a queue no function is registered in
    (``durable_queue_unknown``) or an unregistered function
    (``durable_function_unregistered``); passing both (``durable_selector_conflict``) or an
    empty one (``durable_selector_empty``) fails here. A run no recovery worker selects stays
    ``PENDING``, so some worker must claim every queue. ``run_now`` executes in its caller
    whatever the queue, a re-submit that claims the pending run it converges on included.

    Concurrent scanners are safe (``FOR UPDATE SKIP LOCKED`` + a fence on the terminal
    write), so run this unwrapped on every replica. Do not wrap it in the ``forze_kits``
    singleton lifecycle guard to elect one scanner: the guard holds its lock only while
    startup launches the loop, so replicas that start later scan too, and one that starts
    while another holds the lock runs no scanner at all. Work that must run on one replica at
    a time belongs behind :func:`~forze_kits.lifecycle.leadership_lifecycle_step`. Production
    deployments often prefer an external cron / workflow scheduler over in-process polling.
    """

    startup = _DurableRecoveryBackgroundStartup(
        runner=runner,
        interval=interval,
        jitter=jitter,
        limit=limit,
        max_batches_per_tick=max_batches_per_tick,
        max_concurrency=max_concurrency,
        tenants=tenants,
        queues=None if queues is None else frozenset(queues),
        functions=None if functions is None else frozenset(functions),
        wake=wake,
    )
    shutdown = _DurableRecoveryBackgroundShutdown(startup=startup)

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=shutdown,
        requires_long_running=True,
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _DurableSchedulerBackgroundStartup(LifecycleHook):
    """Start a background task that fires due recurring schedules."""

    scheduler: DurableScheduler
    interval: timedelta
    jitter: float
    limit: int
    max_batches_per_tick: int
    tenants: Callable[[], Sequence[UUID]] | None = None
    specs: Sequence[DurableFunctionSpec[Any, Any]] = ()
    """Durable-function specs whose cron triggers are auto-registered as schedules at
    startup (idempotent — a restart re-uses an unchanged schedule, so no due fire is lost)."""

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(
            lambda self: BackgroundLoopControl(name="durable_scheduler"),
            takes_self=True,
        ),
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
        """Stop the cron-driven loop at its next tick boundary. Idempotent.

        The scheduler only *fires* what is due: it claims nothing and holds no lease, so a tick
        cut short costs no more than the schedules it had not reached — and those are still due
        on the next process's first tick. Stopping between ticks just avoids interrupting a fire
        already under way.
        """

        return await self.control.stop(deadline=deadline)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.interval.total_seconds() <= 0:
            raise exc.configuration("Interval must be positive")

        if not 0.0 <= self.jitter < 1.0:
            raise exc.configuration("Jitter must be in [0, 1)")

        if self.limit < 1:
            raise exc.configuration("Limit must be >= 1")

        if self.max_batches_per_tick < 1:
            raise exc.configuration("Max batches per tick must be >= 1")

    # ....................... #

    async def _drain(self, ctx: ExecutionContext) -> None:
        """Fire due schedules (under whatever tenant is bound) until a sweep comes short."""

        for _ in range(self.max_batches_per_tick):
            fired = await self.scheduler.tick(ctx, limit=self.limit)

            if fired < self.limit:
                break

    # ....................... #

    async def _fire_tick(
        self,
        ctx: ExecutionContext,
        tenants: Sequence[UUID] | None,
    ) -> None:
        if tenants is None:
            await self._drain(ctx)
            return

        for tenant in tenants:
            try:
                with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                    await self._drain(ctx)

            except asyncio.CancelledError:
                raise

            except Exception as error:
                # Wiring is every tenant's; any other error, a configuration one such as
                # this tenant's key state included, must not skip the rest of the shard.
                if is_wiring_error(error):
                    raise

                logger.exception("Durable scheduler failed for tenant", tenant=str(tenant))

    # ....................... #

    async def _ensure_cron_schedules(
        self,
        ctx: ExecutionContext,
        tenants: Sequence[UUID] | None,
    ) -> None:
        if not self.specs:
            return

        if tenants is None:
            await self.scheduler.ensure_cron_schedules(ctx, self.specs)
            return

        for tenant in tenants:
            with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                await self.scheduler.ensure_cron_schedules(ctx, self.specs)

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        tenants = list(self.tenants()) if self.tenants is not None else None

        if tenants is None:
            # One unbound sweep claims due schedules: a tenant-scoped schedule store would
            # refuse every one. The run store is not held to it: each fire enqueues under
            # its schedule's tenant.
            require_tenant_global(resolve_durable_schedule_store(ctx), what="Durable scheduler")

        # Auto-register schedules from declared cron triggers before the fire loop starts.
        await self._ensure_cron_schedules(ctx, tenants)

        async def _loop() -> None:
            while True:
                try:
                    await self._fire_tick(ctx, tenants)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    if is_wiring_error(error):
                        logger.exception(
                            "Durable scheduler hit a wiring error; loop stopped — "
                            "fix the wiring and restart"
                        )
                        return

                    logger.exception("Durable scheduler sweep failed")

                if await self.control.sleep_or_stop(
                    self.interval.total_seconds()
                    * (
                        1.0
                        + current_entropy_source().as_random().uniform(-self.jitter, self.jitter)
                    )
                ):
                    return

        if self.control.running:
            logger.warning("Durable scheduler already running; ignoring duplicate startup")
            return

        self.control.arm()
        self.control.task = asyncio.create_task(_loop(), name=self.control.loop_name)
        ctx.drainables.register(self)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _DurableSchedulerBackgroundShutdown(LifecycleHook):
    """Stop the background durable-scheduler loop.

    Normally a no-op — the runtime stops every registered loop before teardown begins. This is
    the fallback for a hand-driven lifecycle; :meth:`stop` is idempotent.
    """

    startup: _DurableSchedulerBackgroundStartup

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


def durable_scheduler_background_lifecycle_step(
    *,
    scheduler: DurableScheduler,
    interval: timedelta = timedelta(seconds=30),
    jitter: float = 0.2,
    limit: int = 100,
    max_batches_per_tick: int = 100,
    tenants: Callable[[], Sequence[UUID]] | None = None,
    specs: Sequence[DurableFunctionSpec[Any, Any]] = (),
    step_id: StrKey = "durable_scheduler",
) -> LifecycleStep:
    """Build a lifecycle step that fires due recurring schedules on a background interval.

    Each sweep claims due schedules, enqueues one run per schedule, and advances each to its
    next occurrence (fire-once / skip-missed), draining until a sweep is short of *limit*,
    then sleeps *interval* with multiplicative *jitter*; a wiring error stops the loop, while
    one tenant's own configuration error leaves the rest of the shard firing. The enqueued
    runs are executed by
    the recovery scanner / runner — run this alongside
    :func:`durable_recovery_background_lifecycle_step`.

    *specs* auto-registers a schedule for every ``DurableFunctionCronTrigger`` declared on a
    durable-function spec (idempotent — a restart re-uses an unchanged schedule, so no due
    fire is lost), so cron triggers "just schedule" without a manual ``scheduler.put``.

    When *tenants* is set the schedule store is **namespace-tier**: each sweep binds every
    assigned tenant in turn and fires its schedules (and the specs are ensured per tenant);
    the shard is frozen at startup. Omit it for a tagged store (one unbound sweep); a
    tenant-aware schedule store, or one on a client routed per tenant, then fails startup
    (``tenant_global_required``). The run store may be tenant-aware either way: each fire
    enqueues under its schedule's tenant.

    Concurrent schedulers are safe (idempotent run keys + compare-and-set advance), so run
    this unwrapped on every replica. Do not wrap it in the singleton lifecycle guard to
    elect one scheduler: the guard holds its lock only while startup launches the loop, so
    replicas that start later schedule too, and one that starts while another holds the
    lock runs no scheduler at all. Work that must run on one replica at a time belongs behind
    :func:`~forze_kits.lifecycle.leadership_lifecycle_step`. Production deployments often
    prefer an external scheduler over in-process polling.
    """

    startup = _DurableSchedulerBackgroundStartup(
        scheduler=scheduler,
        interval=interval,
        jitter=jitter,
        limit=limit,
        max_batches_per_tick=max_batches_per_tick,
        tenants=tenants,
        specs=specs,
    )
    shutdown = _DurableSchedulerBackgroundShutdown(startup=startup)

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=shutdown,
        requires_long_running=True,
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _DurableRetentionBackgroundStartup(LifecycleHook):
    """Start a background task that periodically purges finished durable runs."""

    older_than: timedelta
    statuses: tuple[DurableRunStatus, ...]
    interval: timedelta
    jitter: float
    limit: int
    max_batches_per_tick: int
    tenants: Callable[[], Sequence[UUID]] | None = None

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(
            lambda self: BackgroundLoopControl(name="durable_retention"),
            takes_self=True,
        ),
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
        """Stop the loop at its next tick boundary. Idempotent; a purge cut short is
        finished by the next process's first tick."""

        return await self.control.stop(deadline=deadline)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.interval.total_seconds() <= 0:
            raise exc.configuration("Interval must be positive")

        if not 0.0 <= self.jitter < 1.0:
            raise exc.configuration("Jitter must be in [0, 1)")

        if self.max_batches_per_tick < 1:
            raise exc.configuration("Max batches per tick must be >= 1")

        check_purge(self.older_than, self.statuses, self.limit)

    # ....................... #

    async def _drain(self, ctx: ExecutionContext) -> None:
        """Purge (under whatever tenant is bound) until a batch comes short."""

        admin = resolve_durable_run_admin(ctx)

        for _ in range(self.max_batches_per_tick):
            purged = await admin.purge_finished(
                self.older_than, statuses=self.statuses, limit=self.limit
            )

            if purged < self.limit:
                break

    # ....................... #

    async def _purge_tick(
        self,
        ctx: ExecutionContext,
        tenants: Sequence[UUID] | None,
    ) -> None:
        if tenants is None:
            await self._drain(ctx)
            return

        for tenant in tenants:
            try:
                with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                    await self._drain(ctx)

            except asyncio.CancelledError:
                raise

            except Exception as error:
                if is_wiring_error(error):
                    raise

                logger.exception("Durable run retention failed for tenant", tenant=str(tenant))

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        tenants = list(self.tenants()) if self.tenants is not None else None
        # Resolved for a shard too: a missing port would otherwise fail each tenant's sweep
        # as that tenant's error, logged and retried forever, while startup succeeded.
        admin = resolve_durable_run_admin(ctx)

        if tenants is None:
            require_tenant_global(admin, what="Durable run retention")

        async def _loop() -> None:
            while True:
                try:
                    await self._purge_tick(ctx, tenants)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    if is_wiring_error(error):
                        logger.exception(
                            "Durable run retention hit a wiring error; loop stopped — "
                            "fix the wiring and restart"
                        )
                        return

                    logger.exception("Durable run retention sweep failed")

                if await self.control.sleep_or_stop(
                    self.interval.total_seconds()
                    * (
                        1.0
                        + current_entropy_source().as_random().uniform(-self.jitter, self.jitter)
                    )
                ):
                    return

        if self.control.running:
            logger.warning("Durable run retention already running; ignoring duplicate startup")
            return

        self.control.arm()
        self.control.task = asyncio.create_task(_loop(), name=self.control.loop_name)
        ctx.drainables.register(self)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _DurableRetentionBackgroundShutdown(LifecycleHook):
    """Stop the background retention loop (fallback for a hand-driven lifecycle)."""

    startup: _DurableRetentionBackgroundStartup

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


def durable_run_retention_lifecycle_step(
    *,
    older_than: timedelta,
    statuses: Sequence[DurableRunStatus] = PURGEABLE_STATUSES,
    interval: timedelta = timedelta(minutes=10),
    jitter: float = 0.2,
    limit: int = 1000,
    max_batches_per_tick: int = 10,
    tenants: Callable[[], Sequence[UUID]] | None = None,
    step_id: StrKey = "durable_run_retention",
) -> LifecycleStep:
    """Build a lifecycle step that deletes finished durable runs older than *older_than*.

    Each sweep calls
    :meth:`~forze.application.contracts.durable.function.DurableRunAdminPort.purge_finished`
    in batches of *limit* until one comes short, at most *max_batches_per_tick* times, so one
    sweep deletes at most ``limit * max_batches_per_tick`` runs; then it sleeps *interval*
    with multiplicative *jitter*. Only the *statuses* in ``PURGEABLE_STATUSES`` can be named,
    so a run that still owes work is never deleted. Needs the run admin port (``admin=True``
    on the run config). A wiring error stops the loop; any other error is logged and retried.

    *tenants* works as on :func:`durable_recovery_background_lifecycle_step`: set it for a
    namespace-tier store, omit it for a tagged one (one unbound sweep purges every tenant's
    runs). Concurrent sweepers never delete a run twice, so run it unwrapped on every replica.
    """

    startup = _DurableRetentionBackgroundStartup(
        older_than=older_than,
        statuses=tuple(statuses),
        interval=interval,
        jitter=jitter,
        limit=limit,
        max_batches_per_tick=max_batches_per_tick,
        tenants=tenants,
    )

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=_DurableRetentionBackgroundShutdown(startup=startup),
        requires_long_running=True,
    )
