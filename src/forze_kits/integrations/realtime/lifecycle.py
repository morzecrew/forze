"""Background wiring for durable realtime signals — relay the outbox to the stream.

Durable signals staged via :meth:`RealtimePublisher.stage` land in the outbox.
This step relays them to the realtime stream after commit, where the gateway
consumes them. A thin convenience over the generic
:func:`outbox_relay_background_lifecycle_step`.
"""

import asyncio
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Any, final
from uuid import UUID

import attrs

from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.outbox import OutboxSpec
from forze.application.contracts.realtime import DEFAULT_REALTIME_GROUP, RealtimeShard
from forze.application.contracts.stream import (
    AckStreamGroupAdminDepKey,
    AckStreamGroupAdminPort,
    StreamSpec,
)
from forze.application.contracts.tenancy import TenantIdentity, require_tenant_global
from forze.application.execution import ExecutionContext
from forze.application.execution.background import (
    DEFAULT_STOP_GRACE_SECONDS,
    BackgroundLoopControl,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import HlcTimestamp, StrKey, current_entropy_source, utcnow
from forze_kits.integrations._logger import logger
from forze_kits.integrations.outbox import outbox_relay_background_lifecycle_step

from .mailbox import (
    CursorDocumentSpec,
    DocumentMailboxCursors,
    DocumentRealtimeMailbox,
    MailboxDocumentSpec,
    MailboxRetention,
    _build_mailbox,  # pyright: ignore[reportPrivateUsage]
    build_realtime_cursors,
    mailbox_retention_marker,
    realtime_mailbox_spec,
)

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class _EnsureGroupStartup(LifecycleHook):
    """Idempotently create the gateway's consumer group at startup."""

    stream_spec: StreamSpec[Any]
    group: str
    start_id: str

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        admin = ctx.deps.resolve_configurable(
            ctx,
            AckStreamGroupAdminDepKey,
            self.stream_spec,
            route=self.stream_spec.name,
        )
        # Runs with no tenant bound: a tenant-scoped stream would refuse the ensure.
        require_tenant_global(admin, what="Realtime group ensure")
        await admin.ensure_group(
            self.group,
            str(self.stream_spec.name),
            start_id=self.start_id,
        )


# ....................... #


def realtime_group_ensure_lifecycle_step(
    *,
    stream_spec: StreamSpec[Any],
    group: str = DEFAULT_REALTIME_GROUP,
    start_id: str = "$",
    step_id: StrKey = "realtime_group",
) -> LifecycleStep:
    """Create the gateway's consumer group on the realtime stream at startup.

    Order this **before** the relay and before serving so a fresh group's ``"$"``
    start does not miss durable signals produced in the startup window. Idempotent
    (a no-op if the group exists). It creates shared infrastructure, so under a
    ``FLEET`` profile wrap it with a singleton lifecycle step. It runs with no tenant bound,
    so a tenant-aware stream fails startup (``tenant_global_required``); use
    :func:`realtime_tenant_group_ensure_lifecycle_step` for one.
    """

    return LifecycleStep(
        id=step_id,
        startup=_EnsureGroupStartup(stream_spec=stream_spec, group=group, start_id=start_id),
        mutates_shared_state=True,
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _EnsureTenantGroupsStartup(LifecycleHook):
    """Idempotently create the gateway's consumer group on **each** assigned tenant's
    realtime stream (tenant-aware)."""

    shard: RealtimeShard
    """The realtime shard."""

    start_id: str
    """The start id to use."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        # Sequential bind/ensure per tenant (a startup hook, not the hot path): under
        # each bound tenant the admin port resolves to that tenant's stream key/partition.
        stream_spec = self.shard.stream_spec

        for tenant in self.shard.tenants:
            with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                admin = ctx.deps.resolve_configurable(
                    ctx,
                    AckStreamGroupAdminDepKey,
                    stream_spec,
                    route=stream_spec.name,
                )
                await admin.ensure_group(
                    self.shard.group,
                    str(stream_spec.name),
                    start_id=self.start_id,
                )


# ....................... #


def realtime_tenant_group_ensure_lifecycle_step(
    *,
    shard: RealtimeShard,
    start_id: str = "$",
    step_id: StrKey = "realtime_tenant_groups",
) -> LifecycleStep:
    """Create the gateway's consumer group on **each** assigned tenant's realtime stream.

    The tenant-aware counterpart of :func:`realtime_group_ensure_lifecycle_step`, paired
    with :class:`~forze_socketio.TenantShardedSignalSource`: the realtime stream route is
    wired ``tenant_aware``, so ensuring the group under each bound tenant creates it on that
    tenant's per-tenant stream key/partition. Pass the **same** :class:`RealtimeShard` the
    sharded source and relay use, so they can't drift. Order it **before** the relay and
    before serving (a fresh group's ``"$"`` start would otherwise miss durable signals
    produced in the startup window). Idempotent; creates shared infrastructure, so under a
    ``FLEET`` profile wrap it with a singleton step.
    """

    return LifecycleStep(
        id=step_id,
        startup=_EnsureTenantGroupsStartup(shard=shard, start_id=start_id),
        mutates_shared_state=True,
    )


# ....................... #


def realtime_relay_lifecycle_step(
    *,
    outbox_spec: OutboxSpec[Any],
    stream_spec: StreamSpec[Any],
    interval: timedelta = timedelta(seconds=2),
    in_order: bool = False,
    step_id: StrKey = "realtime_relay",
) -> LifecycleStep:
    """Relay durable realtime signals from the outbox to the realtime stream.

    Run alongside the gateway: ``stage`` → outbox → (this relay) → stream →
    gateway → emit. The signals carry the outbox event id, so the gateway dedupes
    them for exactly-once delivery. *in_order* relays them in order
    (``OutboxRelay.in_order``).
    """

    return outbox_relay_background_lifecycle_step(
        outbox_spec=outbox_spec,
        transport="stream",
        stream_spec=stream_spec,
        interval=interval,
        in_order=in_order,
        step_id=step_id,
    )


# ....................... #


def realtime_tenant_relay_lifecycle_step(
    *,
    shard: RealtimeShard,
    outbox_spec: OutboxSpec[Any],
    interval: timedelta = timedelta(seconds=2),
    in_order: bool = False,
    step_id: StrKey = "realtime_tenant_relay",
) -> LifecycleStep:
    """Relay durable realtime signals **per assigned tenant** — the tenant-aware on-ramp.

    The tenant-aware counterpart of :func:`realtime_relay_lifecycle_step`, paired with
    :class:`~forze_socketio.TenantShardedSignalSource` and
    :func:`realtime_tenant_group_ensure_lifecycle_step`: when the realtime **outbox** is
    wired ``tenant_aware`` (partitioned), the relay must drain each tenant's partition under
    a bound tenant. Each tick relays every assigned tenant's staged signals to that tenant's
    stream key. Pass the **same** :class:`RealtimeShard` this instance's gateway and
    group-ensure step use (one instance owns a tenant shard end to end). Keep the outbox
    tenant-global and use :func:`realtime_relay_lifecycle_step` instead when you don't need a
    physically-partitioned outbox. *in_order* relays each tenant's signals in order.
    """

    return outbox_relay_background_lifecycle_step(
        outbox_spec=outbox_spec,
        transport="stream",
        stream_spec=shard.stream_spec,
        # the relay step takes a provider; hand it one that returns the shard's fixed
        # snapshot, so it sees the same tenant set as the gateway and group-ensure step
        tenants=lambda: shard.tenants,
        interval=interval,
        in_order=in_order,
        step_id=step_id,
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _StreamTrimStartup(LifecycleHook):
    """Periodically trim the realtime stream below every group's acknowledged horizon."""

    stream_spec: StreamSpec[Any]
    interval: timedelta
    jitter: float
    tenants: Callable[[], Sequence[UUID]] | None

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(
            lambda self: BackgroundLoopControl(
                name=f"realtime_stream_trim:{self.stream_spec.name}"
            ),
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
        """Stop the loop between ticks. Idempotent — a trim is idempotent and monotonic,
        so even a tick cut mid-sweep costs nothing (the next sweep, anywhere, finishes it)."""

        return await self.control.stop(deadline=deadline)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.interval.total_seconds() <= 0:
            raise exc.configuration("Trim interval must be positive")

        if not 0.0 <= self.jitter < 1.0:
            raise exc.configuration("Jitter must be in [0, 1)")

    # ....................... #

    def _admin(self, ctx: ExecutionContext) -> AckStreamGroupAdminPort:
        return ctx.deps.resolve_configurable(
            ctx,
            AckStreamGroupAdminDepKey,
            self.stream_spec,
            route=self.stream_spec.name,
        )

    # ....................... #

    async def _trim_tick(self, ctx: ExecutionContext, tenants: Sequence[UUID] | None) -> None:
        admin = self._admin(ctx)

        if tenants is None:
            await admin.trim_acknowledged(str(self.stream_spec.name))
            return

        for tenant in tenants:
            try:
                with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                    await admin.trim_acknowledged(str(self.stream_spec.name))

            except asyncio.CancelledError:
                raise

            except CoreException as error:
                # A wiring error (misconfigured route, missing dep) does not fix itself
                # by moving to the next tenant or the next tick — let it terminate the
                # loop loudly. Operational failures stay isolated per tenant.
                if error.kind is ExceptionKind.CONFIGURATION:
                    raise

                logger.exception("Realtime stream trim failed for tenant", tenant=str(tenant))

            except Exception:
                logger.exception("Realtime stream trim failed for tenant", tenant=str(tenant))

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        # Freeze the assigned tenant shard at startup (restart to repartition), matching the
        # sharded gateway/relay — a broken provider fails startup loudly, not as a dead task.
        tenants = list(self.tenants()) if self.tenants is not None else None

        if tenants is None:
            # One unbound sweep: a tenant-scoped stream would refuse every one of them.
            require_tenant_global(self._admin(ctx), what="Realtime stream trim")

        if self.control.running:
            logger.warning("Realtime stream trim already running; ignoring duplicate startup")
            return

        self.control.arm()

        async def _loop() -> None:
            while True:
                try:
                    await self._trim_tick(ctx, tenants)
                except asyncio.CancelledError:
                    raise
                except CoreException as error:
                    if error.kind is ExceptionKind.CONFIGURATION:
                        # wiring does not fix itself — terminal, loudly, like every
                        # other supervised loop's configuration posture
                        logger.exception(
                            "Realtime stream trim hit a configuration error; "
                            "loop stopped — fix the wiring and restart"
                        )
                        return

                    logger.exception("Realtime stream trim sweep failed")
                except Exception:
                    logger.exception("Realtime stream trim sweep failed")

                # Multiplicative jitter desynchronizes N replicas' sweeps; racing trims are
                # harmless (the floor is monotonic), this only avoids redundant round trips.
                if await self.control.sleep_or_stop(
                    self.interval.total_seconds()
                    * (
                        1.0
                        + current_entropy_source().as_random().uniform(-self.jitter, self.jitter)
                    )
                ):
                    return

        self.control.task = asyncio.create_task(_loop(), name=self.control.loop_name)
        ctx.drainables.register(self)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _StreamTrimShutdown(LifecycleHook):
    """Stop the trim loop.

    Normally a no-op — the runtime stops every registered loop before teardown begins. This
    is the fallback for a hand-driven lifecycle; ``stop`` is idempotent.
    """

    startup: _StreamTrimStartup

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _MailboxRetentionStartup(LifecycleHook):
    """Periodically sweep the mailbox by age and prune stale device cursors.

    The retention backstop the ack-driven trim cannot be: without it the mailbox has
    **no delete path at all** for a principal whose devices stop acking (the replay cap
    bounds reads, not storage), and cursor rows — one per per-connection fallback key —
    are immortal, each freezing the all-device trim floor wherever it last acked.
    """

    max_age: timedelta
    cursor_max_age: timedelta
    mailbox_builder: Callable[[ExecutionContext], DocumentRealtimeMailbox]
    cursors_builder: Callable[[ExecutionContext], DocumentMailboxCursors]
    interval: timedelta
    jitter: float
    tenants: Callable[[], Sequence[UUID]] | None

    marker: str
    """The lifecycle marker this sweep publishes while it runs.

    Keyed on the mailbox spec and the enforced window rather than on ``step_id``, which
    callers rename: what ``build_realtime_mailbox`` needs is that *this* mailbox has a
    sweeper honouring *that* window. Two channels wire two steps that must not vouch for
    each other, and two windows are two different promises.
    """

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(lambda: BackgroundLoopControl(name="realtime_mailbox_retention")),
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
        """Stop the loop between ticks. Idempotent — a retention sweep is idempotent and
        monotonic, so a tick cut mid-sweep costs nothing (the next sweep finishes it)."""

        return await self.control.stop(deadline=deadline)

    # ....................... #

    async def _sweep(self, ctx: ExecutionContext) -> None:
        now = utcnow()
        entry_cutoff = HlcTimestamp(
            physical_ms=int((now - self.max_age).timestamp() * 1000), logical=0
        )
        cursor_idle_since = now - self.cursor_max_age

        mailbox = self.mailbox_builder(ctx)
        cursors = self.cursors_builder(ctx)

        swept = await mailbox.sweep_older_than(cutoff=entry_cutoff)
        pruned = await cursors.prune_stale(idle_since=cursor_idle_since)

        if swept or pruned:
            logger.info(
                "Realtime mailbox retention sweep",
                entries_swept=swept,
                cursors_pruned=pruned,
            )

    # ....................... #

    async def _sweep_tick(self, ctx: ExecutionContext, tenants: Sequence[UUID] | None) -> None:
        if tenants is None:
            await self._sweep(ctx)
            return

        for tenant in tenants:
            try:
                with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                    await self._sweep(ctx)

            except asyncio.CancelledError:
                raise

            except CoreException as error:
                # A wiring error (misrouted spec, missing dep) does not fix itself by
                # moving to the next tenant — terminate loudly. Operational failures
                # stay isolated per tenant.
                if error.kind is ExceptionKind.CONFIGURATION:
                    raise

                logger.exception("Realtime mailbox retention failed for tenant", tenant=str(tenant))

            except Exception:
                logger.exception("Realtime mailbox retention failed for tenant", tenant=str(tenant))

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        # Freeze the assigned tenant shard at startup (restart to repartition), matching
        # the sharded gateway/relay — a broken provider fails startup loudly.
        tenants = list(self.tenants()) if self.tenants is not None else None

        if tenants is None:
            # One unbound sweep: tenant-scoped collections would refuse every one of them.
            what = "Realtime mailbox retention"
            require_tenant_global(self.mailbox_builder(ctx).query, what=what)
            require_tenant_global(self.cursors_builder(ctx).query, what=what)

        if self.control.running:
            logger.warning("Realtime mailbox retention already running; ignoring duplicate startup")
            return

        self.control.arm()

        # Published as soon as the loop is armed, before the task exists: the sweep's own
        # first tick builds this very mailbox, and that build runs the coverage check.
        # Adding the marker afterwards would leave it depending on the event loop not
        # having scheduled the task yet.
        ctx.lifecycle_started.add(self.marker)

        async def _loop() -> None:
            # The marker means "a sweeper is running for this mailbox and window". Every
            # way out of this loop makes that false, and a stale marker is worse than no
            # marker: it vouches for a window nothing enforces. Retracted in `finally` so
            # a configuration stop, an unexpected raise and cancellation all clear it.
            try:
                while True:
                    try:
                        await self._sweep_tick(ctx, tenants)
                    except asyncio.CancelledError:
                        raise
                    except CoreException as error:
                        if error.kind is ExceptionKind.CONFIGURATION:
                            logger.exception(
                                "Realtime mailbox retention hit a configuration error; "
                                "loop stopped — fix the wiring and restart"
                            )
                            return

                        logger.exception("Realtime mailbox retention sweep failed")
                    except Exception:
                        logger.exception("Realtime mailbox retention sweep failed")

                    # Multiplicative jitter desynchronizes N replicas' sweeps; racing
                    # sweeps are harmless (deletes are idempotent), this only avoids
                    # redundant work.
                    if await self.control.sleep_or_stop(
                        self.interval.total_seconds()
                        * (
                            1.0
                            + current_entropy_source()
                            .as_random()
                            .uniform(-self.jitter, self.jitter)
                        )
                    ):
                        return
            finally:
                ctx.lifecycle_started.discard(self.marker)

        try:
            self.control.task = asyncio.create_task(_loop(), name=self.control.loop_name)
            ctx.drainables.register(self)

        except BaseException:
            # Nothing is sweeping if the task never started or could not be registered.
            # When registration is what failed, the task *is* running, and retracting the
            # marker alone would leave the worst of both: a sweep no drainable can stop
            # (shutdown never learns about it) and no marker claims. Cancel it and put the
            # control back where startup found it, so a retry is a clean start.
            task = self.control.task

            if task is not None:
                task.cancel()

            self.control.task = None
            self.control.event = None
            ctx.lifecycle_started.discard(self.marker)
            raise


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _MailboxRetentionShutdown(LifecycleHook):
    """Stop the retention loop (fallback for a hand-driven lifecycle; idempotent)."""

    startup: _MailboxRetentionStartup

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        # Retracted before the loop stops: past this point no sweeper is running for
        # the mailbox, so a build must not keep believing one is.
        ctx.lifecycle_started.discard(self.startup.marker)

        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


def realtime_mailbox_retention_lifecycle_step(
    *,
    max_age: timedelta,
    cursor_max_age: timedelta | None = None,
    mailbox_spec: MailboxDocumentSpec | None = None,
    cursor_spec: CursorDocumentSpec | None = None,
    interval: timedelta = timedelta(minutes=10),
    jitter: float = 0.2,
    tenants: Callable[[], Sequence[UUID]] | None = None,
    step_id: StrKey = "realtime_mailbox_retention",
) -> LifecycleStep:
    """Periodically delete mailbox entries older than *max_age* and prune device cursors
    idle longer than *cursor_max_age* — the mailbox's **only** storage bound.

    The ack-driven trim follows the all-device cursor floor, and the replay cap bounds
    reads; neither deletes anything for a principal whose devices stop acking, and the
    per-connection cursor fallback mints one immortal row per connection whose stale
    position freezes the trim floor forever. This sweep is the declared retention
    lifecycle: *max_age* is how long offline delivery is owed (an older entry is
    deleted, acked or not); *cursor_max_age* (default: *max_age*, never less) is how
    long a silent device stays in the trim-floor registry — a pruned device replays the
    retained window on its next connect and dedups by envelope id.

    Deletes are idempotent and monotonic, so any interval and any number of concurrent
    sweepers are safe, so run the sweep unwrapped on every replica. A singleton step does
    not make it one sweeper: the guard holds its lock only while startup launches the loop,
    so later replicas sweep too, and one that starts while another holds the lock never
    sweeps. Work that must run on one replica at a time belongs behind
    :func:`~forze_kits.lifecycle.leadership_lifecycle_step`.
    *tenants* mirrors the sharded gateway: on ``tenant_aware``
    mailbox/cursor routes, pass ``lambda: shard.tenants`` to sweep each assigned
    tenant's collections; ``None`` sweeps the tenant-global collections once, and fails
    startup over tenant-scoped ones (``tenant_global_required``).
    """

    # The window rules live on the declaration, so the sweep states its window as one and
    # lets `__attrs_post_init__` check it. Validating here as well drifted: the same
    # misconfiguration raised an uncoded error through this door and a
    # `realtime_mailbox_retention_invalid` one through `MailboxRetention`.
    retention = MailboxRetention(max_age=max_age, cursor_max_age=cursor_max_age)
    # From the declaration, not recomputed: the marker keys this same property, so the
    # sweep cannot enforce one window while vouching for another. The `or` is a type
    # narrowing and never a fallback — the property is optional only for an *unbounded*
    # declaration, and this step's max_age is required, so it is always Some here.
    resolved_cursor_age = retention.resolved_cursor_max_age or max_age

    if interval.total_seconds() <= 0:
        raise exc.configuration("Mailbox retention interval must be positive")

    if not 0.0 <= jitter < 1.0:
        raise exc.configuration("Jitter must be in [0, 1)")

    resolved_mailbox = mailbox_spec if mailbox_spec is not None else realtime_mailbox_spec()
    # The marker this sweep publishes: the mailbox it covers *and* the window it enforces,
    # so a build declaring a different window is not silently vouched for.
    marker = mailbox_retention_marker(str(resolved_mailbox.name), retention)

    startup = _MailboxRetentionStartup(
        max_age=max_age,
        cursor_max_age=resolved_cursor_age,
        # The sweep's own build takes the private path: it cannot wait for its own marker.
        mailbox_builder=lambda ctx: _build_mailbox(ctx, spec=resolved_mailbox),
        cursors_builder=lambda ctx: build_realtime_cursors(ctx, spec=cursor_spec),
        interval=interval,
        jitter=jitter,
        tenants=tenants,
        marker=marker,
    )

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=_MailboxRetentionShutdown(startup=startup),
        requires_long_running=True,
    )


# ....................... #


def realtime_stream_trim_lifecycle_step(
    *,
    stream_spec: StreamSpec[Any],
    interval: timedelta = timedelta(seconds=60),
    jitter: float = 0.2,
    tenants: Callable[[], Sequence[UUID]] | None = None,
    step_id: StrKey = "realtime_stream_trim",
) -> LifecycleStep:
    """Periodically trim the realtime stream below every group's **acknowledged** horizon.

    The precise companion to the blunt retention cap
    (``RedisStreamConfig.retention_max_entries``): each sweep calls
    ``AckStreamGroupAdminPort.trim_acknowledged``, which removes only entries every consumer
    group on the stream has been delivered *and* has acked — an undelivered or pending entry
    is never touched, so the sweep cannot outrun a slow or crashed gateway. Keep the cap as
    the backstop (a group nobody reads holds the floor forever; the cap still bounds the
    stream); run this to keep steady-state memory near the group's real horizon instead of
    the cap.

    Safe on any interval and on every node concurrently (the floor is monotonic; racing
    trims are wasted round trips, not hazards), so run it unwrapped on every node. A
    singleton lifecycle step does not make it one sweeper: the guard holds its lock only
    while startup launches the loop, so later nodes trim too, and one that starts while
    another holds the lock never trims. Work that must run on one node at a time belongs
    behind :func:`~forze_kits.lifecycle.leadership_lifecycle_step`.

    *tenants* mirrors the sharded gateway/relay: on a ``tenant_aware`` (per-tenant key)
    stream route, each sweep binds every assigned tenant in turn and trims its per-tenant
    stream key — pass ``lambda: shard.tenants`` from the same
    :class:`~forze.application.contracts.realtime.RealtimeShard` the other components use.
    ``None`` (the default) sweeps the tenant-global stream once, and fails startup over a
    tenant-scoped one (``tenant_global_required``).
    """

    startup = _StreamTrimStartup(
        stream_spec=stream_spec,
        interval=interval,
        jitter=jitter,
        tenants=tenants,
    )

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=_StreamTrimShutdown(startup=startup),
        requires_long_running=True,
    )
