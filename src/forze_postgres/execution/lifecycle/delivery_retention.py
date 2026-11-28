"""Partitions for an outbox's delivery log: made ahead, and dropped past their retention.

A consume-storage outbox with a ``delivery_log`` appends a row there for every delivery, and
the log is range-partitioned on ``published_at`` so that dropping a partition is its whole
retention. forze declares the table and its ``DEFAULT`` partition; this step keeps the rest,
on the database's clock: the partitions from the current period to *ahead* periods on, and
none wholly older than the retention. A row that lands in ``DEFAULT`` because nothing covered
its time is reported, never moved or deleted.
"""

import asyncio
import hashlib
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, cast, final
from uuid import UUID

import attrs
from psycopg import sql

from forze.application.contracts.deps import backend_of
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.outbox import OutboxSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.contracts.tenancy.routed_client_base import RoutedTenantClientBase
from forze.application.execution import ExecutionContext
from forze.application.execution.background import (
    DEFAULT_STOP_GRACE_SECONDS,
    BackgroundLoopControl,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import StrKey, current_entropy_source

from ...adapters.outbox import PostgresOutboxStore
from ...kernel.client.port import PostgresClientPort
from ...kernel.gateways.base import PostgresQualifiedName
from ...kernel.relation import is_static_relation, resolve_postgres_qname
from .._logger import logger
from .capabilities import POSTGRES_CLIENT_CAPABILITY

# ----------------------- #

type DeliveryLogPeriod = Literal["hour", "day"]
"""How much time one partition of the log covers, aligned to UTC."""

_PERIOD: Final[dict[str, timedelta]] = {"hour": timedelta(hours=1), "day": timedelta(days=1)}
_STAMP: Final[dict[str, str]] = {"hour": "%Y%m%d%H", "day": "%Y%m%d"}
_DIGITS: Final[dict[str, int]] = {"hour": 10, "day": 8}
_IDENTIFIER_BYTES: Final = 63

_NOW: Final = "SELECT now(), date_trunc(%(period)s, now(), 'UTC')"

# Each partition with its range, parsed from the bound Postgres prints. An unbounded side
# (MINVALUE, MAXVALUE) parses as NULL.
_PARTITIONS: Final = """
SELECT c.relname,
       pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT',
       (regexp_match(pg_get_expr(c.relpartbound, c.oid), 'FROM \\(''([^'']+)''\\)'))[1]::timestamptz,
       (regexp_match(pg_get_expr(c.relpartbound, c.oid), 'TO \\(''([^'']+)''\\)'))[1]::timestamptz
  FROM pg_inherits i
  JOIN pg_class c ON c.oid = i.inhrelid
 WHERE i.inhparent = (
       SELECT p.oid FROM pg_class p JOIN pg_namespace n ON n.oid = p.relnamespace
        WHERE n.nspname = %(schema)s AND p.relname = %(name)s AND p.relkind = 'p'
 )
"""

_PARENT: Final = """
SELECT EXISTS (
    SELECT 1 FROM pg_class p JOIN pg_namespace n ON n.oid = p.relnamespace
     WHERE n.nspname = %(schema)s AND p.relname = %(name)s AND p.relkind = 'p'
)
"""


# ....................... #


@final
@attrs.frozen(kw_only=True)
class _Partition:
    name: str
    is_default: bool
    lower: datetime | None
    upper: datetime | None


@final
@attrs.frozen(kw_only=True)
class DeliveryLogRotation:
    """What one rotation of a delivery log did."""

    table: str
    """The log, ``schema.name``."""

    created: tuple[str, ...] = ()
    """Partitions made ahead."""

    dropped: tuple[str, ...] = ()
    """Partitions wholly older than the retention, detached and dropped."""

    held: tuple[str, ...] = ()
    """Partitions not made or not dropped this time, each with why; the next rotation tries
    again."""

    default_rows: int = 0
    """Rows in the ``DEFAULT`` partition: deliveries no partition covered when they landed."""

    skipped: bool = False
    """Another worker was rotating this log, so this one did nothing."""


# ....................... #


def partition_name(table: str, start: datetime, period: DeliveryLogPeriod) -> str:
    """``<table>_YYYYMMDD`` for a day, ``<table>_YYYYMMDDHH`` for an hour, in UTC.

    :raises CoreException: ``configuration`` when the name does not fit one identifier.
    """

    name = f"{table}_{start.astimezone(UTC).strftime(_STAMP[period])}"

    if len(name.encode()) > _IDENTIFIER_BYTES:
        raise exc.configuration(
            f"Delivery log {table!r} is too long a name for its partitions: {name!r} is over "
            f"{_IDENTIFIER_BYTES} bytes",
            code="delivery_log_name_too_long",
        )

    return name


def _is_ours(name: str, table: str, period: DeliveryLogPeriod) -> bool:
    """Whether *name* is one of this step's partitions of *table*, and so may be dropped."""

    stamp = name.removeprefix(f"{table}_")

    return stamp != name and len(stamp) == _DIGITS[period] and stamp.isdigit()


def _overlaps(start: datetime, end: datetime, partition: _Partition) -> bool:
    return (partition.lower is None or partition.lower < end) and (
        partition.upper is None or partition.upper > start
    )


def _lock_key(table: PostgresQualifiedName) -> int:
    """The advisory lock one log's rotation holds, the same in every process."""

    digest = hashlib.blake2b(
        f"forze.outbox.delivery_log:{table.string()}".encode(), digest_size=8
    ).digest()

    return int.from_bytes(digest, "big", signed=True)


# ....................... #


async def rotate_delivery_log(
    client: PostgresClientPort,
    table: PostgresQualifiedName,
    *,
    period: DeliveryLogPeriod,
    ahead: int,
    retention: timedelta,
    lock_timeout: timedelta,
) -> DeliveryLogRotation:
    """Make *table*'s partitions from the current period to *ahead* periods on, and drop
    those whose range ends at least *retention* ago, in one transaction.

    The transaction first takes an advisory lock for the log, and does nothing when another
    worker holds it. Each partition is built apart and then attached, and each drop is a
    detach then a drop, under *lock_timeout*: a partition whose lock is not granted in time,
    whose range the ``DEFAULT`` partition already holds rows in, or that overlaps one the
    application made, is left for the next rotation. Only partitions named as this step names
    them are dropped, and never ``DEFAULT``.

    :raises CoreException: ``configuration`` when *table* is not a partitioned table.
    """

    label = table.string()
    params = {"schema": table.schema, "name": table.name}

    async with client.transaction():
        if not await client.fetch_value(
            "SELECT pg_try_advisory_xact_lock(%(key)s)", {"key": _lock_key(table)}
        ):
            return DeliveryLogRotation(table=label, skipped=True)

        if not await client.fetch_value(_PARENT, params):
            raise exc.configuration(
                f"Delivery log {label} is not a partitioned table, so it has no partitions "
                "to keep. Create it as forze schema sql prints it.",
                code="delivery_log_not_partitioned",
            )

        await client.execute(
            sql.SQL("SET LOCAL lock_timeout = {}").format(
                sql.Literal(f"{max(int(lock_timeout.total_seconds() * 1000), 1)}ms")
            )
        )
        now, current = cast(
            tuple[datetime, datetime],
            await client.fetch_one(_NOW, {"period": period}, row_factory="tuple"),
        )
        partitions = [
            _Partition(name=name, is_default=is_default, lower=lower, upper=upper)
            for name, is_default, lower, upper in await client.fetch_all(
                _PARTITIONS, params, row_factory="tuple"
            )
        ]
        default = next((p for p in partitions if p.is_default), None)
        ranges = [p for p in partitions if not p.is_default]
        names = {p.name for p in partitions}
        step = _PERIOD[period]
        created: list[str] = []
        dropped: list[str] = []
        held: list[str] = []
        default_rows = 0

        if default is not None:
            default_rows = int(
                await client.fetch_value(
                    sql.SQL("SELECT count(*) FROM {}").format(
                        sql.Identifier(table.schema, default.name)
                    )
                )
                or 0
            )

        for k in range(ahead + 1):
            start = current + k * step
            end = start + step
            name = partition_name(table.name, start, period)

            if name in names:
                continue

            if any(_overlaps(start, end, p) for p in ranges):
                held.append(f"{name}: another partition covers part of its range")
                continue

            reason = await _attach(client, table, name, start, end)

            if reason is None:
                created.append(name)

            else:
                held.append(f"{name}: {reason}")

        horizon = now - retention

        for partition in ranges:
            if not _is_ours(partition.name, table.name, period):
                continue

            if partition.upper is None or partition.upper > horizon:
                continue

            reason = await _drop(client, table, partition.name)

            if reason is None:
                dropped.append(partition.name)

            else:
                held.append(f"{partition.name}: {reason}")

    return DeliveryLogRotation(
        table=label,
        created=tuple(created),
        dropped=tuple(dropped),
        held=tuple(held),
        default_rows=default_rows,
    )


async def _attach(
    client: PostgresClientPort,
    table: PostgresQualifiedName,
    name: str,
    start: datetime,
    end: datetime,
) -> str | None:
    """Build *name* apart and attach it for ``[start, end)``; why not, or ``None``."""

    partition = sql.Identifier(table.schema, name)

    try:
        # A savepoint each, so one refusal leaves the partitions made before it.
        async with client.transaction():
            await client.execute(
                sql.SQL("CREATE TABLE {} (LIKE {})").format(partition, table.ident())
            )
            # ATTACH takes SHARE UPDATE EXCLUSIVE on the log, which an insert does not wait on.
            await client.execute(
                sql.SQL("ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}) TO ({})").format(
                    table.ident(), partition, sql.Literal(start), sql.Literal(end)
                )
            )

    except CoreException as error:
        return _refusal(error)

    return None


async def _drop(client: PostgresClientPort, table: PostgresQualifiedName, name: str) -> str | None:
    """Detach *name* and drop it; why not, or ``None``.

    Postgres refuses ``DETACH PARTITION … CONCURRENTLY`` while a ``DEFAULT`` partition exists,
    so the detach takes the log's ``ACCESS EXCLUSIVE`` lock as a drop would, under the short
    lock timeout.
    """

    partition = sql.Identifier(table.schema, name)

    try:
        async with client.transaction():
            await client.execute(
                sql.SQL("ALTER TABLE {} DETACH PARTITION {}").format(table.ident(), partition)
            )
            await client.execute(sql.SQL("DROP TABLE {}").format(partition))

    except CoreException as error:
        return _refusal(error)

    return None


def _refusal(error: CoreException) -> str:
    """Why a partition was left, without the server's message: it names the log's rows."""

    code = getattr(error, "code", None)
    # The client maps the driver's error and chains it, SQLSTATE and all.
    state = getattr(error.__cause__, "sqlstate", None)

    if state == "23514":
        return "the DEFAULT partition holds rows in its range"

    if state == "55P03":
        return "its lock was not granted within the lock timeout"

    return f"refused ({state or code or error.kind.value})"


# ....................... #


def _log_is_global(store: PostgresOutboxStore[Any]) -> bool:
    """Whether every tenant would rotate the same log: one static table, one database."""

    return is_static_relation(cast(Any, store.config.delivery_log)) and not isinstance(
        store.client, RoutedTenantClientBase
    )


@final
@attrs.define(slots=True, kw_only=True)
class _DeliveryLogRetentionStartup(LifecycleHook):
    """Periodically rotate the delivery log of each outbox route."""

    specs: Sequence[OutboxSpec[Any]]
    period: DeliveryLogPeriod
    ahead: int
    retention: timedelta
    lock_timeout: timedelta
    interval: timedelta
    jitter: float
    tenants: Callable[[], Sequence[UUID]] | None

    control: BackgroundLoopControl = attrs.field(
        default=attrs.Factory(
            lambda: BackgroundLoopControl(name="postgres_delivery_log_retention")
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
        """Stop the loop between ticks. A rotation is one transaction, so a tick cut short
        rolls back whole and the next one does its work."""

        return await self.control.stop(deadline=deadline)

    # ....................... #

    def _store(self, ctx: ExecutionContext, spec: OutboxSpec[Any]) -> PostgresOutboxStore[Any]:
        route = str(spec.name)
        store = backend_of(ctx.outbox.admin(spec))

        if not isinstance(store, PostgresOutboxStore):
            raise exc.configuration(
                f"Outbox route {route!r} is not a Postgres outbox, so it has no delivery log "
                "to keep",
                details={"route": route},
            )

        config = store.config

        if config.delivery_log is None:
            raise exc.configuration(
                f"Outbox route {route!r} keeps no delivery log (delivery_log=None)",
                details={"route": route},
            )

        # A pass's insert waits behind a drop's lock: past its statement timeout, it fails.
        if self.lock_timeout >= config.pass_statement_timeout:
            raise exc.configuration(
                f"Delivery log lock_timeout ({self.lock_timeout}) must be under outbox route "
                f"{route!r}'s pass_statement_timeout ({config.pass_statement_timeout}), or a "
                "pass waiting behind a drop fails",
                code="delivery_log_lock_timeout_too_long",
                details={"route": route},
            )

        return store

    # ....................... #

    async def _rotate(
        self,
        stores: Mapping[str, PostgresOutboxStore[Any]],
        tenant: UUID | None = None,
    ) -> None:
        seen: set[tuple[int, str]] = set()

        for route, store in stores.items():
            try:
                table = await resolve_postgres_qname(cast(Any, store.config.delivery_log), tenant)
                # Routes sharing one log, through one client, rotate it once a tick.
                log = (id(store.client), table.string())

                if log in seen:
                    continue

                seen.add(log)
                rotation = await rotate_delivery_log(
                    store.client,
                    table,
                    period=self.period,
                    ahead=self.ahead,
                    retention=self.retention,
                    lock_timeout=self.lock_timeout,
                )

            except asyncio.CancelledError:
                raise

            except Exception as error:
                if isinstance(error, CoreException) and error.kind is ExceptionKind.CONFIGURATION:
                    raise

                logger.exception(
                    "Postgres delivery log retention failed",
                    route=route,
                    tenant=str(tenant) if tenant is not None else None,
                )
                continue

            _report(route, tenant, rotation)

    async def _tick(
        self,
        ctx: ExecutionContext,
        stores: Mapping[str, PostgresOutboxStore[Any]],
        tenants: Sequence[UUID] | None,
    ) -> None:
        if tenants is None:
            await self._rotate(stores)
            return

        for tenant in tenants:
            with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                await self._rotate(stores, tenant)

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        tenants = list(self.tenants()) if self.tenants is not None else None
        stores = {str(spec.name): self._store(ctx, spec) for spec in self.specs}

        for route, store in stores.items():
            if tenants is None and not _log_is_global(store):
                raise exc.configuration(
                    f"Outbox route {route!r} keeps a delivery log per tenant, so its retention "
                    "needs the tenants to rotate: pass tenants=",
                    code="tenant_global_required",
                    details={"route": route},
                )

            if tenants is not None and _log_is_global(store):
                raise exc.configuration(
                    f"Outbox route {route!r} keeps one delivery log for every tenant, so "
                    "rotating it once per tenant would rotate the same table each time. Rotate "
                    "it in a step without tenants=.",
                    details={"route": route},
                )

        if tenants is not None and not tenants:
            logger.warning(
                "Postgres delivery log retention was assigned no tenants; it rotates nothing "
                "until restarted"
            )

        if self.control.running:
            logger.warning(
                "Postgres delivery log retention already running; ignoring duplicate startup"
            )
            return

        self.control.arm()

        async def _loop() -> None:
            while True:
                try:
                    await self._tick(ctx, stores, tenants)

                except asyncio.CancelledError:
                    raise

                except CoreException as error:
                    if error.kind is ExceptionKind.CONFIGURATION:
                        logger.exception(
                            "Postgres delivery log retention hit a configuration error; "
                            "loop stopped — fix the wiring and restart"
                        )
                        return

                    logger.exception("Postgres delivery log retention failed")

                except Exception:
                    logger.exception("Postgres delivery log retention failed")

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


def _report(route: str, tenant: UUID | None, rotation: DeliveryLogRotation) -> None:
    where = {"route": route, "table": rotation.table}

    if tenant is not None:
        where["tenant"] = str(tenant)

    if rotation.created or rotation.dropped:
        logger.info(
            "Postgres delivery log rotated",
            **where,
            created=list(rotation.created),
            dropped=list(rotation.dropped),
        )

    for reason in rotation.held:
        logger.warning(
            "Postgres delivery log partition left for the next rotation", **where, why=reason
        )

    # Rows there were delivered with no partition for their time, and block a partition
    # over that time from attaching until they are moved.
    if rotation.default_rows:
        logger.warning(
            "Postgres delivery log has rows in its DEFAULT partition",
            **where,
            rows=rotation.default_rows,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class _DeliveryLogRetentionShutdown(LifecycleHook):
    """Stop the rotation loop (fallback for a hand-driven lifecycle; idempotent)."""

    startup: _DeliveryLogRetentionStartup

    async def __call__(self, ctx: ExecutionContext) -> None:
        clock = asyncio.get_running_loop()
        await self.startup.stop(deadline=clock.time() + DEFAULT_STOP_GRACE_SECONDS)


# ....................... #


def postgres_delivery_log_retention_lifecycle_step(
    *,
    specs: Sequence[OutboxSpec[Any]],
    retention: timedelta,
    period: DeliveryLogPeriod = "day",
    ahead: int = 2,
    lock_timeout: timedelta = timedelta(milliseconds=100),
    interval: timedelta = timedelta(minutes=10),
    jitter: float = 0.2,
    tenants: Callable[[], Sequence[UUID]] | None = None,
    step_id: StrKey = "postgres_delivery_log_retention",
) -> LifecycleStep:
    """Keep the partitions of consume-storage outboxes' delivery logs, on an interval.

    Each tick, for each route in *specs*, makes the log's partitions from the current period
    to *ahead* periods on, and detaches and drops those whose range ended at least
    *retention* ago, by the database's clock (:func:`rotate_delivery_log`). A partition
    covers one *period* in UTC and is named ``<log>_YYYYMMDD`` for a day or
    ``<log>_YYYYMMDDHH`` for an hour; other partitions are never dropped, and ``DEFAULT`` is
    only counted. So a delivery stays in the log for at least *retention*, and one period
    more at most.

    Each rotation takes an advisory lock for its log and skips when another worker holds
    it, so the step runs on every replica.

    :param specs: Outbox routes whose delivery logs to keep; each must be a Postgres outbox
        with a ``delivery_log``.
    :param retention: How long a delivery is kept, at least.
    :param period: How much time one partition covers: ``"day"`` or ``"hour"``.
    :param ahead: Partitions made past the current period's.
    :param lock_timeout: How long a partition's create or drop waits for its lock before it
        is left for the next tick; under every route's ``pass_statement_timeout``.
    :param interval: Time between rotations.
    :param jitter: Fraction of *interval* each sleep varies by, in ``[0, 1)``.
    :param tenants: For logs kept per tenant (a per-tenant resolver, or a client routed per
        tenant), the tenants to rotate in turn, read once at startup. ``None`` rotates
        tenant-global logs, and fails startup over a per-tenant one.
    :param step_id: Unique step id.
    :returns: A lifecycle step that needs a long-running process.
    :raises CoreException: ``configuration`` for no *specs*, a non-positive *retention*,
        *lock_timeout* or *interval*, an *ahead* below 1, a *jitter* outside ``[0, 1)``, or an
        *interval* that can outrun the partitions made ahead.
    """

    if not specs:
        raise exc.configuration("Postgres delivery log retention needs at least one outbox spec")

    if period not in _PERIOD:
        raise exc.configuration(f"Delivery log period must be 'day' or 'hour', got {period!r}")

    if retention.total_seconds() <= 0:
        raise exc.configuration("Delivery log retention must be positive")

    if ahead < 1:
        raise exc.configuration("Delivery log retention must make at least one partition ahead")

    if lock_timeout.total_seconds() <= 0 or interval.total_seconds() <= 0:
        raise exc.configuration("Delivery log lock_timeout and interval must be positive")

    if not 0.0 <= jitter < 1.0:
        raise exc.configuration("Jitter must be in [0, 1)")

    # The longest sleep must not outlast the partitions made ahead of it.
    if interval * (1.0 + jitter) >= _PERIOD[period] * ahead:
        raise exc.configuration(
            f"Delivery log retention sleeps up to {interval * (1.0 + jitter)}, longer than the "
            f"{ahead} {period} partition(s) it makes ahead: lower interval or raise ahead",
            code="delivery_log_interval_too_long",
        )

    startup = _DeliveryLogRetentionStartup(
        specs=tuple(specs),
        period=period,
        ahead=ahead,
        retention=retention,
        lock_timeout=lock_timeout,
        interval=interval,
        jitter=jitter,
        tenants=tenants,
    )

    return LifecycleStep(
        id=step_id,
        startup=startup,
        shutdown=_DeliveryLogRetentionShutdown(startup=startup),
        requires=(POSTGRES_CLIENT_CAPABILITY,),
        requires_long_running=True,
    )
