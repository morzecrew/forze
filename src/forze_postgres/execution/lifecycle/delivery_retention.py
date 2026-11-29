"""Partitions for an outbox's delivery log: made ahead, and dropped past their retention.

A consume-storage outbox with a ``delivery_log`` appends a row there for every delivery, and
the log is range-partitioned on ``published_at`` so that dropping a partition is its whole
retention. forze declares the table and its ``DEFAULT`` partition; this step keeps its own
partitions beside them, on the database's clock: from the current period to *ahead* periods
on, and none wholly older than the retention. A row that lands in ``DEFAULT`` because nothing
covered its time is reported, never moved or deleted.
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
_IDENTIFIER_BYTES: Final = 63

PARTITION_MARK: Final = "forze delivery log partition"
"""The comment on every partition a rotation makes; only a partition carrying it is dropped."""

DEFAULT_ROWS_COUNTED: Final = 10_000
"""Rows of the ``DEFAULT`` partition a rotation counts at most, so a large one stays cheap."""

_NOW: Final = "SELECT now(), date_trunc(%(period)s, now(), 'UTC')"

_LOCK: Final = "SELECT pg_try_advisory_xact_lock(%(key)s)"

_BOUND: Final = (
    "SELECT set_config('lock_timeout', %(timeout)s, true), "
    "set_config('statement_timeout', %(timeout)s, true)"
)

_PARENT: Final = """
SELECT EXISTS (
    SELECT 1 FROM pg_class p JOIN pg_namespace pn ON pn.oid = p.relnamespace
     WHERE pn.nspname = %(schema)s AND p.relname = %(name)s AND p.relkind = 'p'
)
"""

# Each partition where it lives, with its range parsed from the bound Postgres prints, and
# whether a rotation made it. An unbounded side (MINVALUE, MAXVALUE) parses as NULL. The bound
# is printed with no relation (0), so reading it opens no partition: a locked one cannot stall it.
_PARTITIONS: Final = """
SELECT n.nspname, c.relname,
       pg_get_expr(c.relpartbound, 0) = 'DEFAULT',
       coalesce(obj_description(c.oid, 'pg_class') = %(mark)s, false),
       (regexp_match(pg_get_expr(c.relpartbound, 0), 'FROM \\(''([^'']+)''\\)'))[1]::timestamptz,
       (regexp_match(pg_get_expr(c.relpartbound, 0), 'TO \\(''([^'']+)''\\)'))[1]::timestamptz
  FROM pg_inherits i
  JOIN pg_class c ON c.oid = i.inhrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE i.inhparent = (
       SELECT p.oid FROM pg_class p JOIN pg_namespace pn ON pn.oid = p.relnamespace
        WHERE pn.nspname = %(schema)s AND p.relname = %(name)s AND p.relkind = 'p'
 )
"""

# The same partition read again under the lock, still attached, still a rotation's, still
# past the retention by the database's clock now.
_EXPIRED: Final = """
SELECT EXISTS (
    SELECT 1
      FROM pg_inherits i
      JOIN pg_class c ON c.oid = i.inhrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE i.inhparent = (
           SELECT p.oid FROM pg_class p JOIN pg_namespace pn ON pn.oid = p.relnamespace
            WHERE pn.nspname = %(schema)s AND p.relname = %(name)s AND p.relkind = 'p'
     )
       AND n.nspname = %(child_schema)s AND c.relname = %(child)s
       AND obj_description(c.oid, 'pg_class') = %(mark)s
       AND (regexp_match(pg_get_expr(c.relpartbound, 0), 'TO \\(''([^'']+)''\\)'))[1]::timestamptz
           <= now() - make_interval(secs => %(retention_s)s)
)
"""

# Whether a partition's name is taken, and by a partition of the log.
_EXISTING: Final = """
SELECT to_regclass(format('%%I.%%I', %(schema)s::text, %(name)s::text)) IS NOT NULL,
       EXISTS (
           SELECT 1 FROM pg_inherits i
            WHERE i.inhrelid = to_regclass(format('%%I.%%I', %(schema)s::text, %(name)s::text))
              AND i.inhparent = to_regclass(format('%%I.%%I', %(schema)s::text, %(parent)s::text))
       )
"""

_BUSY: Final = "another worker is rotating the log"
_COLLISION: Final = "a table of that name exists outside the log"
_GONE: Final = ""

_DROP_STATEMENTS: Final = 4
"""Statements a drop runs while it holds the log: its lock, the reread, the detach, the drop."""


# ....................... #


@final
@attrs.frozen(kw_only=True)
class _Partition:
    schema: str
    name: str
    catch_all: bool
    """The ``DEFAULT`` partition."""

    made: bool
    """A rotation made it, so a rotation may drop it."""

    lower: datetime | None
    upper: datetime | None


@final
@attrs.frozen(kw_only=True)
class _State:
    now: datetime
    current: datetime
    partitions: tuple[_Partition, ...]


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

    default_rows: int | None = 0
    """Rows in the ``DEFAULT`` partition, deliveries no partition covered when they landed,
    counted up to :data:`DEFAULT_ROWS_COUNTED` after the rotation; ``None`` when the count
    did not finish within the lock timeout."""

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


def check_rotation(
    *, period: str, ahead: int, retention: timedelta, lock_timeout: timedelta
) -> None:
    """Refuse rotation settings that would drop live partitions or make none ahead.

    A retention of zero or less moves the cutoff to now or past it, so the current period's
    partition would be dropped with the deliveries landing in it.

    :raises CoreException: ``configuration``.
    """

    if period not in _PERIOD:
        raise exc.configuration(f"Delivery log period must be 'day' or 'hour', got {period!r}")

    if retention.total_seconds() <= 0:
        raise exc.configuration("Delivery log retention must be positive")

    if ahead < 1:
        raise exc.configuration("Delivery log retention must make at least one partition ahead")

    if lock_timeout.total_seconds() <= 0:
        raise exc.configuration("Delivery log lock_timeout must be positive")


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
    those whose range ends at least *retention* ago.

    Every step is a short transaction of its own that first takes an advisory lock for the
    log, so two workers never rotate it at once: one reads the partitions, doing nothing when
    another worker holds the lock; then each partition ahead is built apart, attached and
    marked :data:`PARTITION_MARK`; then each expired partition carrying that mark is locked,
    read again and detached and dropped. So a lock on the log or on ``DEFAULT`` lasts for one
    partition at a time, however many are made or dropped. Every statement runs at most
    *lock_timeout*, its lock wait included: a partition whose lock is not granted in time,
    whose check of ``DEFAULT`` runs longer, whose range ``DEFAULT`` already holds rows in, or
    that overlaps one the application made, is left for the next rotation. An unmarked
    partition, ``DEFAULT`` included, is never dropped.

    Each step must commit on its own, so the rotation refuses to run inside a transaction:
    there its steps would be savepoints, and their locks would last until the caller's
    commit.

    :raises CoreException: ``configuration`` for settings :func:`check_rotation` refuses, or
        when *table* is not a partitioned table; ``precondition``
        (``delivery_log_rotation_in_transaction``) inside a transaction.
    """

    check_rotation(period=period, ahead=ahead, retention=retention, lock_timeout=lock_timeout)

    if client.is_in_transaction():
        raise exc.precondition(
            "A delivery log rotation commits each partition on its own, so it cannot run "
            "inside a transaction: call it outside one",
            code="delivery_log_rotation_in_transaction",
        )

    label = table.string()

    async with client.transaction():
        if not await _hold(client, table, lock_timeout):
            return DeliveryLogRotation(table=label, skipped=True)

        state = await _read(client, table, period)

    created, held = await _make_ahead(
        client, table, state, period=period, ahead=ahead, lock_timeout=lock_timeout
    )
    dropped: list[str] = []
    horizon = state.now - retention

    for partition in state.partitions:
        if not partition.made or partition.upper is None or partition.upper > horizon:
            continue

        outcome = await _drop(
            client, table, partition, retention=retention, lock_timeout=lock_timeout
        )

        if outcome is None:
            dropped.append(partition.name)

        elif outcome != _GONE:
            held.append(f"{partition.name}: {outcome}")

            if outcome == _BUSY:
                break

    return DeliveryLogRotation(
        table=label,
        created=tuple(created),
        dropped=tuple(dropped),
        held=tuple(held),
        default_rows=await _count_default(client, table, state, lock_timeout=lock_timeout),
    )


async def _hold(
    client: PostgresClientPort, table: PostgresQualifiedName, lock_timeout: timedelta
) -> bool:
    """Take the log's advisory lock for this transaction, and bound each statement in it,
    its lock wait included, by *lock_timeout*; ``False`` when another worker holds the log.

    The statement bound is what keeps a pass short: an attach checks ``DEFAULT`` under a lock
    that a delivery landing there waits on, and the step keeps four times *lock_timeout*, a
    drop's hold on the log, under every route's ``pass_statement_timeout``.
    """

    if not await client.fetch_value(_LOCK, {"key": _lock_key(table)}):
        return False

    timeout = f"{max(int(lock_timeout.total_seconds() * 1000), 1)}ms"
    await client.execute(_BOUND, {"timeout": timeout})

    return True


async def _read(
    client: PostgresClientPort, table: PostgresQualifiedName, period: DeliveryLogPeriod
) -> _State:
    params = {"schema": table.schema, "name": table.name}

    if not await client.fetch_value(_PARENT, params):
        raise exc.configuration(
            f"Delivery log {table.string()} is not a partitioned table, so it has no "
            "partitions to keep. Create it as forze schema sql prints it.",
            code="delivery_log_not_partitioned",
        )

    now, current = cast(
        tuple[datetime, datetime],
        await client.fetch_one(_NOW, {"period": period}, row_factory="tuple"),
    )
    rows = await client.fetch_all(
        _PARTITIONS, {**params, "mark": PARTITION_MARK}, row_factory="tuple"
    )
    partitions = tuple(
        _Partition(
            schema=schema, name=name, catch_all=catch_all, made=made, lower=lower, upper=upper
        )
        for schema, name, catch_all, made, lower, upper in rows
    )
    # The driver returns the instants in the session's zone; arithmetic on them there would
    # move with its clock changes.
    return _State(now=now.astimezone(UTC), current=current.astimezone(UTC), partitions=partitions)


async def _count_default(
    client: PostgresClientPort,
    table: PostgresQualifiedName,
    state: _State,
    *,
    lock_timeout: timedelta,
) -> int | None:
    """``DEFAULT``'s rows, up to :data:`DEFAULT_ROWS_COUNTED`, in a transaction of its own;
    ``None`` when the count does not finish within *lock_timeout*.

    Apart from the rest, so a ``DEFAULT`` that is locked, or large and mostly dead, costs only
    its count, never the partitions made or dropped.
    """

    default = next((p for p in state.partitions if p.catch_all), None)

    if default is None:
        return 0

    count = sql.SQL("SELECT count(*) FROM (SELECT 1 FROM {} LIMIT %(cap)s) AS kept").format(
        sql.Identifier(default.schema, default.name)
    )

    try:
        async with client.transaction():
            if not await _hold(client, table, lock_timeout):
                return None

            return int(await client.fetch_value(count, {"cap": DEFAULT_ROWS_COUNTED}) or 0)

    except CoreException:
        return None


async def _make_ahead(
    client: PostgresClientPort,
    table: PostgresQualifiedName,
    state: _State,
    *,
    period: DeliveryLogPeriod,
    ahead: int,
    lock_timeout: timedelta,
) -> tuple[list[str], list[str]]:
    """The partitions made, and those left with why."""

    names = {(p.schema, p.name) for p in state.partitions}
    ranges = [p for p in state.partitions if not p.catch_all]
    step = _PERIOD[period]
    # In UTC, as the partitions are aligned: a zone with clock changes would shift them.
    current = state.current.astimezone(UTC)
    created: list[str] = []
    held: list[str] = []

    for k in range(ahead + 1):
        start = current + k * step
        end = start + step
        name = partition_name(table.name, start, period)

        if (table.schema, name) in names:
            continue

        if any(_overlaps(start, end, p) for p in ranges):
            held.append(f"{name}: another partition covers part of its range")
            continue

        outcome = await _attach(client, table, name, start, end, lock_timeout=lock_timeout)

        if outcome is None:
            created.append(name)

        elif outcome != _GONE:
            held.append(f"{name}: {outcome}")

            if outcome == _BUSY:
                break

    return created, held


async def _attach(
    client: PostgresClientPort,
    table: PostgresQualifiedName,
    name: str,
    start: datetime,
    end: datetime,
    *,
    lock_timeout: timedelta,
) -> str | None:
    """Build *name* apart, attach it for ``[start, end)`` and mark it, in a transaction of
    its own; ``None`` when made, :data:`_GONE` when another worker made it meanwhile, or why
    it was left.

    Its own transaction, so ``DEFAULT``, which the attach locks while it checks it, is
    released before the next partition is made.
    """

    partition = sql.Identifier(table.schema, name)

    try:
        async with client.transaction():
            if not await _hold(client, table, lock_timeout):
                return _BUSY

            exists, attached = cast(
                tuple[bool, bool],
                await client.fetch_one(
                    _EXISTING,
                    {"schema": table.schema, "name": name, "parent": table.name},
                    row_factory="tuple",
                ),
            )

            # Made meanwhile by another worker, or a table of the application's in the way.
            if attached:
                return _GONE

            if exists:
                return _COLLISION

            await client.execute(
                sql.SQL("CREATE TABLE {} (LIKE {})").format(partition, table.ident())
            )
            # ATTACH takes SHARE UPDATE EXCLUSIVE on the log, which an insert does not wait on.
            await client.execute(
                sql.SQL("ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}) TO ({})").format(
                    table.ident(), partition, sql.Literal(start), sql.Literal(end)
                )
            )
            await client.execute(
                sql.SQL("COMMENT ON TABLE {} IS {}").format(partition, sql.Literal(PARTITION_MARK))
            )

    except CoreException as error:
        return _refusal(error)

    return None


async def _drop(
    client: PostgresClientPort,
    table: PostgresQualifiedName,
    partition: _Partition,
    *,
    retention: timedelta,
    lock_timeout: timedelta,
) -> str | None:
    """Detach *partition* and drop it, in a transaction of its own; ``None`` when dropped,
    :data:`_GONE` when it no longer needs dropping, or why it was left.

    Its own transaction, so the log's ``ACCESS EXCLUSIVE`` lock is held for this one drop.
    Postgres refuses ``DETACH PARTITION … CONCURRENTLY`` while a ``DEFAULT`` partition exists,
    so the detach takes that lock as a drop would. The log and the partition are locked
    before the partition is read again, in the order the detach takes them, so its mark
    cannot be cleared, by a ``COMMENT`` the lock waits out, between the read and the drop.
    """

    child = sql.Identifier(partition.schema, partition.name)
    params = {
        "schema": table.schema,
        "name": table.name,
        "child_schema": partition.schema,
        "child": partition.name,
        "mark": PARTITION_MARK,
        # Seconds, not days: an interval with days subtracts in the session's zone, which
        # moves with its clock changes, while the read compares elapsed time.
        "retention_s": retention.total_seconds(),
    }

    try:
        async with client.transaction():
            if not await _hold(client, table, lock_timeout):
                return _BUSY

            await client.execute(
                sql.SQL("LOCK TABLE ONLY {}, ONLY {} IN ACCESS EXCLUSIVE MODE").format(
                    table.ident(), child
                )
            )

            # Another worker may have dropped it, or the application taken its mark back,
            # since this rotation read the partitions.
            if not await client.fetch_value(_EXPIRED, params):
                return _GONE

            await client.execute(
                sql.SQL("ALTER TABLE {} DETACH PARTITION {}").format(table.ident(), child)
            )
            await client.execute(sql.SQL("DROP TABLE {}").format(child))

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

    # The statement bound equals the lock bound, so a lock wait can end either way.
    if state == "57014":
        return "it did not finish within the lock timeout"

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
        """Stop the loop between ticks. Each partition made or dropped commits on its own, so
        a tick cut short keeps what it finished, and a later tick does what is still due."""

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
        # A drop holds the log from its LOCK through its DROP, each statement bounded by
        # lock_timeout, so the whole hold, not one statement, must stay under the pass's.
        if self.lock_timeout * _DROP_STATEMENTS >= config.pass_statement_timeout:
            raise exc.configuration(
                f"Delivery log lock_timeout ({self.lock_timeout}) times {_DROP_STATEMENTS}, "
                "the statements a drop holds the log across, must be under outbox route "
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
        seen: set[tuple[int, str, str]] = set()

        for route, store in stores.items():
            try:
                table = await resolve_postgres_qname(cast(Any, store.config.delivery_log), tenant)
                # Routes sharing one log, through one client, rotate it once a tick.
                log = (id(store.client), table.schema, table.name)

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

            except CoreException as error:
                # A wiring error does not fix itself on the next route or tenant: stop loudly.
                if error.kind is ExceptionKind.CONFIGURATION:
                    raise

                _failed(route, tenant)
                continue

            # One route's or tenant's failure must not stop the others' rotation.
            except Exception:
                _failed(route, tenant)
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


def _failed(route: str, tenant: UUID | None) -> None:
    logger.exception(
        "Postgres delivery log retention failed",
        route=route,
        tenant=str(tenant) if tenant is not None else None,
    )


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
    if rotation.default_rows is None:
        logger.warning("Postgres delivery log's DEFAULT partition could not be counted", **where)

    elif rotation.default_rows:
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
    covers one *period* in UTC, is named ``<log>_YYYYMMDD`` for a day or ``<log>_YYYYMMDDHH``
    for an hour, and is marked :data:`PARTITION_MARK`; a partition without the mark is never
    dropped, whatever its name, and ``DEFAULT`` is only counted. So a delivery stays in the
    log for at least *retention*. Past it, a partition goes at the first tick after its
    period ends: one period, one sleep (*interval* with its *jitter*) and one tick's own run
    more at most, while each drop is granted its lock within *lock_timeout*. A drop that is
    not waits for a later tick.

    Each rotation takes an advisory lock for its log and skips when another worker holds
    it, so the step runs on every replica.

    :param specs: Outbox routes whose delivery logs to keep; each must be a Postgres outbox
        with a ``delivery_log``.
    :param retention: How long a delivery is kept, at least.
    :param period: How much time one partition covers: ``"day"`` or ``"hour"``.
    :param ahead: Partitions made past the current period's.
    :param lock_timeout: How long each statement of a partition's create or drop runs, its
        lock wait included, before it is left for the next tick; four times it must be under
        every route's ``pass_statement_timeout``.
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

    check_rotation(period=period, ahead=ahead, retention=retention, lock_timeout=lock_timeout)

    if interval.total_seconds() <= 0:
        raise exc.configuration("Delivery log interval must be positive")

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
