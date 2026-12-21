"""Postgres platform client: connection pool, transactions, and query API.

Provides an async Postgres client built on psycopg and psycopg_pool with
context-bound transactions (including nested savepoints) and configurable
pooling. Query methods use :meth:`PostgresClient.execute`-style API with
optional dict/tuple row factories.
"""

from pydantic import SecretStr

from forze_postgres._compat import require_psycopg

require_psycopg()

# ....................... #

import asyncio
import os
import socket
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    asynccontextmanager,
    nullcontext,
    suppress,
)
from contextvars import ContextVar
from datetime import timedelta
from typing import Any, Final, Literal, final, overload
from weakref import WeakKeyDictionary

import attrs
from psycopg import AsyncConnection, Column, OperationalError, capabilities, pq, sql
from psycopg.abc import Params, QueryNoTemplate
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from forze.application.contracts.pools import ConnectionPoolStats
from forze.application.contracts.transaction import require_tx_lock_in_transaction
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.base.exceptions import CoreException, exc
from forze.base.exceptions._utils import reraise_mapped
from forze.base.primitives import JsonDict, uuid4

from .. import transport
from .._logger import logger
from .errors import copy_data_error, exc_interceptor, pool_acquire_error
from .helpers import isolation_level_enum
from .port import PostgresClientPort
from .read_only_root import bypass_read_only_root
from .session_settings import local_settings_statement, scoped_local_settings
from .types import RowFactory
from .value_objects import (
    DeadlinePushdownPolicy,
    PostgresConfig,
    PostgresTransactionOptions,
)

# ----------------------- #

ADVISORY_KEY_OUT_OF_RANGE_CODE: Final[str] = "advisory_key_out_of_range"
"""Error code for an advisory lock key that is not a signed 64-bit ``int``."""

_XACT_LOCK: Final[dict[bool, sql.SQL]] = {
    False: sql.SQL("SELECT pg_advisory_xact_lock(%s)"),
    True: sql.SQL("SELECT pg_advisory_xact_lock_shared(%s)"),
}
"""The transaction-scoped advisory lock statement, by ``shared``."""

_SESSION_LOCK: Final[dict[bool, tuple[sql.SQL, sql.SQL]]] = {
    False: (sql.SQL("SELECT pg_advisory_lock(%s)"), sql.SQL("SELECT pg_advisory_unlock(%s)")),
    True: (
        sql.SQL("SELECT pg_advisory_lock_shared(%s)"),
        sql.SQL("SELECT pg_advisory_unlock_shared(%s)"),
    ),
}
"""The session-scoped advisory lock and unlock statements, by ``shared``."""


def _check_advisory_key(key: int) -> None:
    """Refuse a key Postgres's ``bigint`` lock functions would not take as one.

    ``bool`` is refused with the rest of the ``int`` subclasses: it would lock key 0 or 1.
    """

    if type(key) is not int or not -(2**63) <= key < 2**63:
        raise exc.precondition(
            f"An advisory lock key is a signed 64-bit int, got {key!r}; derive one with "
            "forze.base.primitives.advisory_lock_key.",
            code=ADVISORY_KEY_OUT_OF_RANGE_CODE,
        )


# ....................... #


def _prepare_copy(
    target: tuple[str, str],
    columns: Sequence[str],
    *,
    binary: bool,
    column_types: Sequence[str] | None,
) -> tuple[sql.Composed, list[str], list[int]]:
    """Check the arguments describe a possible load, and compose its statement.

    Split out so :meth:`PostgresClient.copy_rows` reads as prepare → copy → map instead of
    interleaving refusals with the transfer. Returns the statement, the column names, and
    the indices of binary json columns that need per-row checking (see
    :func:`_reject_json_text`) — empty whenever that check cannot apply.
    """

    schema, table = target
    names = list(columns)

    if not names:
        # `COPY t () FROM STDIN` is a syntax error, and an empty column list is far more
        # likely a caller that built the list dynamically and got nothing back.
        raise exc.configuration("copy_rows requires at least one column.")

    if column_types is not None:
        if not binary:
            # Silently ignoring it would leave the caller believing they pinned types.
            raise exc.configuration(
                "copy_rows column_types applies to binary mode only; pass binary=True.",
            )

        if len(column_types) != len(names):
            raise exc.configuration(
                f"copy_rows got {len(column_types)} column_types for {len(names)} columns.",
            )

    json_columns = (
        [
            index
            for index, declared in enumerate(column_types)
            if declared.strip().lower() in {"json", "jsonb"}
        ]
        if binary and column_types is not None
        else []
    )

    statement = sql.SQL("COPY {target} ({cols}) FROM STDIN{fmt}").format(
        target=sql.SQL(".").join([sql.Identifier(schema), sql.Identifier(table)]),
        cols=sql.SQL(", ").join(sql.Identifier(name) for name in names),
        fmt=sql.SQL(" (FORMAT BINARY)") if binary else sql.SQL(""),
    )

    return statement, names, json_columns


# ....................... #


def _reject_json_text(
    row: Sequence[Any],
    json_columns: Sequence[int],
    names: Sequence[str],
) -> None:
    """Refuse a ``str`` bound for a binary json/jsonb column.

    psycopg would dump it as a JSON string scalar rather than a document, so the column
    would hold ``"{\\"a\\": 1}"`` where the caller meant ``{"a": 1}`` — no error, wrong data.
    Empty ``json_columns`` (the usual case) makes this a no-op the caller never pays for.
    """

    for index in json_columns:
        if index < len(row) and isinstance(row[index], str):
            raise exc.validation(
                f"copy_rows got a str for binary json column {names[index]!r}; "
                "pass a mapping (or psycopg's Jsonb) so it lands as a document, "
                "not as a quoted string.",
                code="copy_type_mismatch",
            )


# ....................... #


def _timeout_ms(t: timedelta) -> int:
    """Convert a timeout to a positive Postgres ``*_timeout`` millisecond value."""

    ms = int(t.total_seconds() * 1000)

    return max(1, ms)


# ....................... #


def _left_clean(conn: AsyncConnection) -> bool:
    """Whether *conn* came out of a failed pipeline idle and out of pipeline mode."""

    pgconn = conn.pgconn

    return (
        pgconn.pipeline_status == pq.PipelineStatus.OFF
        and pgconn.transaction_status == pq.TransactionStatus.IDLE
    )


# ....................... #


def _pool_configure_for_config(  # type: ignore[no-untyped-def]
    cfg: PostgresConfig,
):
    """Return an async pool ``configure`` callback, or ``None`` if nothing to set."""

    if not any(
        (
            cfg.statement_timeout,
            cfg.lock_timeout,
            cfg.idle_in_transaction_session_timeout,
            cfg.application_name,
        ),
    ):
        return None

    async def configure(conn: AsyncConnection) -> None:
        async with conn.cursor() as cur:
            if cfg.application_name is not None:
                await cur.execute(
                    sql.SQL("SET application_name = {}").format(
                        sql.Literal(cfg.application_name),
                    ),
                )

            if cfg.statement_timeout is not None:
                await cur.execute(
                    sql.SQL("SET statement_timeout = {}").format(
                        sql.Literal(_timeout_ms(cfg.statement_timeout)),
                    ),
                )

            if cfg.lock_timeout is not None:
                await cur.execute(
                    sql.SQL("SET lock_timeout = {}").format(
                        sql.Literal(_timeout_ms(cfg.lock_timeout)),
                    ),
                )

            if cfg.idle_in_transaction_session_timeout is not None:
                await cur.execute(
                    sql.SQL("SET idle_in_transaction_session_timeout = {}").format(
                        sql.Literal(_timeout_ms(cfg.idle_in_transaction_session_timeout)),
                    ),
                )

        # The SETs opened a transaction; the pool discards a connection left in it. A session
        # SET survives the commit.
        await conn.commit()

    return configure


# ....................... #


_checkout_deadline: ContextVar[float | None] = ContextVar("pg_checkout_deadline", default=None)
"""Event-loop time the checkout waiting in this context gives up at, or ``None``.

Set by :meth:`PostgresClient._acquire` while it waits for a connection. psycopg_pool runs the
``check`` callback in that same task, so the check ends with the checkout instead of a whole
acquire timeout after it starts, which time spent queued would otherwise be added to."""

_PING_FLOOR = 1.0
"""Seconds a ping always gets (at most the acquire timeout), however near the checkout's deadline.

psycopg_pool hands a returned connection to the longest waiter, which under saturation is the
one nearest its deadline. Cutting that ping at the deadline would discard a healthy connection
on most handovers, and every reconnect deepens the overload."""


async def _ping(conn: AsyncConnection, deadline: float) -> None:
    """Run psycopg_pool's connection check, failing it if it is still running at *deadline*.

    Not a cancelling timeout: psycopg answers a cancellation by sending the server a cancel
    request, then waits for the query again, and nothing ends that wait when the server has
    stopped answering. Shutting the socket down under the ping fails its read at once instead,
    and leaves the connection broken, so the pool discards it.

    :param deadline: Event-loop time (:meth:`asyncio.AbstractEventLoop.time`) to give up at.
    :raises TimeoutError: The ping returned just as the deadline shut its socket down.
    """

    shut = False

    def shut_down() -> None:
        nonlocal shut
        shut = True

        with (
            suppress(OSError, OperationalError),
            socket.socket(fileno=os.dup(conn.pgconn.socket)) as sock,
        ):
            sock.shutdown(socket.SHUT_RDWR)

    breaker = asyncio.get_running_loop().call_at(deadline, shut_down)

    try:
        await AsyncConnectionPool.check_connection(conn)

    finally:
        breaker.cancel()

    if shut:
        raise TimeoutError("Postgres connection check timed out")


# ....................... #


def _report_sweep(sweep: asyncio.Task[None]) -> None:
    """Log a failed sweep. Reading its exception also keeps asyncio from reporting it as
    never retrieved when every checkout stopped waiting for it first."""

    if not sweep.cancelled() and (error := sweep.exception()) is not None:
        logger.warning("Postgres pool sweep failed: %s", error)


# ....................... #


def _pool_check(
    pool: Callable[[], AsyncConnectionPool],
    timeout: timedelta,
    *,
    returned: Mapping[AsyncConnection, float] | None = None,
    idle_after: timedelta = timedelta(0),
) -> Callable[[AsyncConnection], Awaitable[None]]:
    """Return a pool ``check`` callback: ping the connection, and sweep the pool if it is dead.

    A restart or failover ends every pooled session at once. psycopg_pool answers a failed
    check by trying the next idle connection, but backs off between attempts (0s, ~1s, ~2s,
    ~4s), so a checkout that meets four dead connections in turn outlasts its acquire timeout.
    :meth:`~psycopg_pool.AsyncConnectionPool.check` drops every dead idle connection in one
    pass instead, and the retry then gets a live one. Concurrent failures share one sweep. No
    checkout can cancel it: it holds the idle connections outside the pool while it runs, and
    a cancelled checkout must not strand them there.

    The check ends at the checkout's deadline (:data:`_checkout_deadline`), or *timeout* after
    it starts when no checkout set one; past it the check fails and the sweep carries on. A
    ping still gets :data:`_PING_FLOOR`, so a checkout handed a connection that does not answer
    can overrun its acquire timeout by that much. The sweep's own pings have no bound
    (``check()`` takes none): on a connection that stops answering it waits until TCP gives up.

    A connection *returned* records as given back less than *idle_after* ago is handed out
    without a ping (HikariCP's alive-bypass window). The sweep does not go through this
    callback, so it still pings every idle connection.

    :param pool: Returns the pool the callback belongs to; called only on a failed check.
    :param timeout: The client's acquire timeout.
    :param returned: Event-loop time each connection was last given back to the pool after a
        clean checkout; ``None`` pings every checkout.
    :param idle_after: Idle time from which a returned connection is pinged again.
    """

    seconds = timeout.total_seconds()
    floor = min(seconds, _PING_FLOOR)
    window = idle_after.total_seconds()
    sweep: asyncio.Task[None] | None = None

    async def check(conn: AsyncConnection) -> None:
        nonlocal sweep

        loop = asyncio.get_running_loop()
        now = loop.time()

        if (
            returned is not None
            and (last := returned.get(conn)) is not None
            and now - last < window
        ):
            return

        deadline = now + seconds

        if (checkout := _checkout_deadline.get()) is not None:
            deadline = min(deadline, checkout)

        try:
            await _ping(conn, max(deadline, now + floor))

        except Exception:
            if sweep is None or sweep.done():
                sweep = asyncio.create_task(pool().check())
                sweep.add_done_callback(_report_sweep)

            # `wait`, not `shield`: it never cancels the sweep, and leaves its error to
            # `_report_sweep` rather than to whichever checkout happens to be waiting.
            await asyncio.wait([sweep], timeout=max(0.0, deadline - loop.time()))
            raise

    return check


# ....................... #


async def _pool_reset_transaction_attributes(conn: AsyncConnection) -> None:
    """Pool ``reset`` callback: clear transaction-shaping attributes on check-in.

    Second belt against transaction-option leaks (the first is the ``finally``
    restore in :meth:`PostgresClient.transaction`): even if a code path forgets
    to restore ``read_only`` / ``isolation_level``, no connection ever re-enters
    the pool with them set. psycopg_pool invokes ``reset`` only after bringing
    the connection to IDLE (or discards it), and psycopg's attribute setters are
    pure client-side when the connection is idle — ``_set_read_only_gen`` /
    ``_set_isolation_level_gen`` only update the cached ``BEGIN`` statement, no
    SQL is sent — so this costs no round-trip. The ``is not None`` guards keep
    the common check-in (nothing leaked) entirely allocation- and lock-free.

    Also the second belt for ``autocommit`` (the first is the ``finally``
    restore in :meth:`PostgresClient._statement_conn`): a connection must never
    re-enter the pool in autocommit mode, or later transactional work on it
    would silently skip ``BEGIN``. ``_set_autocommit_gen`` is likewise pure
    client-side on an idle connection, and the truthiness guard keeps the clean
    check-in a no-op.
    """

    if conn.isolation_level is not None:
        await conn.set_isolation_level(None)

    if conn.read_only is not None:
        await conn.set_read_only(None)

    if conn.autocommit:
        await conn.set_autocommit(False)


# ....................... #


@attrs.define(slots=True)
class _PendingTx:
    """Lazy root-transaction state held in a context var until first use.

    The :class:`AsyncExitStack` is entered around the scope body; materialization
    pushes the pooled connection, the ``BEGIN`` (``conn.transaction()``), the
    option-restore callback, and the ``__ctx_conn`` reset onto it. The stack is
    unwound with the real exception info when the scope body exits, so an error
    after materialization rolls back (a bare ``aclose()`` would commit on error).
    """

    options: PostgresTransactionOptions
    stack: AsyncExitStack
    conn: AsyncConnection | None = None
    statement_timeout_ms: int | None = None
    """A deadline-derived ``statement_timeout`` (ms) to set right after ``BEGIN``, carried
    here so applying the backstop never forces this lazy scope to check out early — it is
    applied at materialization, on the first real statement's connection."""
    lock: asyncio.Lock = attrs.field(factory=asyncio.Lock)
    """Serializes materialization so concurrent first statements in one scope open
    a single transaction (not one each)."""
    local_settings: dict[str, str] | None = None
    """Transaction-local settings carried by :meth:`PostgresClient.carry_local_settings`,
    set right after ``BEGIN`` at materialization, as the deadline's timeout is."""


# ....................... #


@final
@attrs.define(slots=True)
class PostgresClient(PostgresClientPort):
    """Async Postgres client with connection pooling and context-bound transactions.

    Must be initialized with a DSN via :meth:`initialize` before use. Uses context
    variables to share a single connection per logical request; nested
    :meth:`transaction` blocks reuse the same connection and use savepoints.
    Query methods acquire a connection from the pool or the current transaction
    context and auto-commit when not inside a transaction.
    """

    __pool: AsyncConnectionPool | None = attrs.field(default=None, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __ctx_conn: ContextVar[AsyncConnection | None] = attrs.field(
        factory=lambda: ContextVar(
            "pg_conn",
            default=None,
        ),
        init=False,
    )
    __ctx_depth: ContextVar[int] = attrs.field(
        factory=lambda: ContextVar("pg_tx_depth", default=0),
        init=False,
    )
    __ctx_pending: ContextVar["_PendingTx | None"] = attrs.field(
        factory=lambda: ContextVar("pg_tx_pending", default=None),
        init=False,
    )
    """Per-scope lazy-transaction state: set on root scope entry, materialized on
    first query. ``None`` outside a lazy root scope (and always in eager mode)."""

    __ctx_local_settings: ContextVar[Mapping[str, str] | None] = attrs.field(
        factory=lambda: ContextVar("pg_local_settings", default=None),
        init=False,
    )
    """Settings :meth:`local_settings` sets before every statement in its scope."""

    __ctx_identity: ContextVar[dict[str, str] | None] = attrs.field(
        factory=lambda: ContextVar("pg_tx_identity", default=None),
        init=False,
    )
    """The settings values a root transaction runs as, recorded from the first that sets
    them; shared by its savepoints, ``None`` outside a transaction."""

    __ctx_carried: ContextVar[Mapping[str, str] | None] = attrs.field(
        factory=lambda: ContextVar("pg_tx_carried", default=None),
        init=False,
    )
    """What :meth:`carry_local_settings` has set in the current :meth:`transaction` scope and
    the scopes enclosing it; every scope's exit restores the value its entry found, so a
    savepoint's settings are forgotten with it. ``None`` outside a transaction scope."""

    __lazy_tx: bool = attrs.field(default=False, init=False)
    """Whether root transaction scopes defer pool checkout to the first query."""

    __opened: int = attrs.field(default=0, init=False)
    """How many pools :meth:`initialize` has opened (see :meth:`open_count`)."""

    # Connection options
    __acquire_timeout: timedelta = attrs.field(default=timedelta(seconds=5), init=False)
    __max_concurrent_queries: int = attrs.field(default=1, init=False)
    """Cap for parallel operations that each checkout a pool connection."""

    __deadline_pushdown: DeadlinePushdownPolicy | None = attrs.field(default=None, init=False)
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """Invocation-deadline ``statement_timeout`` push-down policy, or ``None`` when disabled
    (set from config in :meth:`initialize`)."""

    __gather_sem: asyncio.Semaphore | None = attrs.field(default=None, init=False)
    """Pool-wide limiter for :func:`~forze_postgres.kernel.client.gather_db_work`."""

    __returned_at: "WeakKeyDictionary[AsyncConnection, float] | None" = attrs.field(
        default=None,
        init=False,
    )
    """Event-loop time each connection was last given back after a clean checkout, read by the
    checkout check to skip a recent one's ping. ``None`` when every checkout is pinged (or none
    is); weak, so a connection the pool discards drops out."""

    __idle_window: float = attrs.field(default=0.0, init=False)
    """``check_idle_after`` in seconds: a checkout held this long or longer vouches for nothing."""

    __init_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False)

    # ....................... #
    # Lifecycle

    async def initialize(
        self,
        dsn: str | SecretStr,
        *,
        config: PostgresConfig = PostgresConfig(),
        acquire_timeout: timedelta = timedelta(seconds=5),
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_postgres:PostgresClient",
    ) -> None:
        """Creates and opens the connection pool.

        Idempotent; safe to call multiple times. A later call opens nothing.
        Concurrent calls serialize on an internal lock so only one coroutine
        performs the setup. The leg is admitted before the pool exists, with what the policy
        asks for and the string leaves unset filled in.

        :param dsn: Database connection string.
        :param config: Pool configuration. Defaults to :class:`PostgresConfig`.
        :param acquire_timeout: Timeout when acquiring a connection from the pool.
        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the
            leg the client opened, and the call raises where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg; no connection is opened.
        """

        async with self.__init_lock:
            if self.__pool is not None:
                # Opened by an earlier call: a guard this one brings judges the open leg too.
                if transport_guard is not None and self.__leg is not None:
                    leg = attrs.evolve(self.__leg, target=transport_target)
                    previous = self.__guard

                    with previous.changing(transport_guard):
                        transport_guard.check(leg)

                        if transport_guard is not previous:
                            previous.forget(id(self))

                        transport_guard.admit(leg, owner=id(self))
                    self.__guard = transport_guard

                return

            if config.max_concurrent_queries is not None:
                self.__max_concurrent_queries = config.max_concurrent_queries

            else:
                self.__max_concurrent_queries = max(1, config.max_size - config.pool_headroom)

            self.__lazy_tx = config.lazy_transaction

            self.__deadline_pushdown = (
                DeadlinePushdownPolicy(statement_timeout_cap=config.statement_timeout)
                if config.push_invocation_deadline
                else None
            )

            configure = _pool_configure_for_config(config)

            if isinstance(dsn, SecretStr):
                dsn = dsn.get_secret_value()

            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            dsn = transport.apply(dsn, guard.policy)
            leg = transport.leg(dsn, target=transport_target)

            self.__returned_at = (
                WeakKeyDictionary()
                if config.check_on_checkout and config.check_idle_after > timedelta(0)
                else None
            )
            self.__idle_window = config.check_idle_after.total_seconds()

            try:
                guard.admit(leg, owner=id(self))
                self.__leg = leg
                self.__guard = guard
                pool = AsyncConnectionPool(
                    conninfo=dsn,
                    open=False,
                    min_size=config.min_size,
                    max_size=config.max_size,
                    max_lifetime=config.max_lifetime.total_seconds(),
                    max_idle=config.max_idle.total_seconds(),
                    reconnect_timeout=config.reconnect_timeout.total_seconds(),
                    num_workers=config.num_workers,
                    configure=configure,
                    check=(
                        _pool_check(
                            lambda: pool,
                            acquire_timeout,
                            returned=self.__returned_at,
                            idle_after=config.check_idle_after,
                        )
                        if config.check_on_checkout
                        else None
                    ),
                    reset=_pool_reset_transaction_attributes,
                )

                self.__acquire_timeout = acquire_timeout

                self.__gather_sem = asyncio.Semaphore(self.__max_concurrent_queries)

                # Open before assigning so a failed open doesn't leave the guard
                # satisfied with an unopened pool.
                await pool.open()

            except BaseException:
                guard.forget(id(self))
                raise

            self.__pool = pool  # type: ignore[assignment]
            self.__opened += 1
            logger.trace("Postgres pool opened")

    # ....................... #

    @property
    def transport_guard(self) -> TransportGuard:
        """The guard the pool's leg was admitted with, for a connection opened beside it."""

        return self.__guard

    # ....................... #

    async def close(self) -> None:
        """Closes the connection pool. No-op if not initialized."""

        async with self.__init_lock:
            if self.__pool is None:
                return

            try:
                await self.__pool.close()

            finally:
                self.__pool = None
                self.__gather_sem = None
                self.__guard.forget(id(self))

            logger.trace("Postgres pool closed")

    # ....................... #

    def open_count(self) -> int:
        """How many pools this client has opened: changes each time :meth:`initialize` opens
        one, perhaps to another database or as another role, so a fact proven on one pool is
        not trusted on the next."""

        return self.__opened

    # ....................... #

    def __require_pool(self) -> AsyncConnectionPool:
        """Returns the active pool. Raises :exc:`InfrastructureError` if not initialized."""

        if self.__pool is None:
            raise exc.internal("Postgres client is not initialized")

        return self.__pool

    # ....................... #

    def connection_pool_stats(self) -> ConnectionPoolStats | None:
        """Snapshot the connection pool for ``instrument_connection_pools``.

        Read from psycopg_pool's public ``get_stats()``, which copies in-memory counters and
        takes no lock. ``in_use`` is ``pool_size - pool_available``: connections checked out,
        or being opened or reopened by the pool, as the protocol defines it. The two are read
        one after the other while the event loop may grow the pool, so ``in_use`` is clamped
        at zero.

        ``waiting`` is psycopg_pool's ``requests_waiting``. A caller that timed out stays in
        it until a connection is returned to the pool, so it stays above zero while every
        connection is held or the database is unreachable, after those callers have left.

        :returns: The snapshot, or ``None`` before :meth:`initialize` and after :meth:`close`.
        """

        pool = self.__pool

        if pool is None:
            return None

        stats = pool.get_stats()
        idle = stats["pool_available"]

        return ConnectionPoolStats(
            in_use=max(stats["pool_size"] - idle, 0),
            idle=idle,
            max_size=stats["pool_max"],
            waiting=stats["requests_waiting"],
        )

    # ....................... #

    @staticmethod
    def __connection_errors(pool: AsyncConnectionPool) -> int:
        """Failed connection attempts the pool has counted, absent meaning none yet."""

        return int(pool.get_stats().get("connections_errors", 0) or 0)

    # ....................... #

    @asynccontextmanager
    async def _acquire(self) -> AsyncGenerator[AsyncConnection]:
        """Check a connection out of the pool, classifying a failure to get one.

        Every checkout goes through here so the two causes of a ``PoolTimeout`` are told apart
        in one place: the counter is sampled either side of the wait and handed to
        :func:`~forze_postgres.kernel.client.errors.pool_acquire_error`, which reads a rise as
        the pool failing to connect rather than merely being full.

        Only the *acquisition* is translated. A ``PoolTimeout`` raised by the body — a nested
        checkout inside a caller's transaction, say — belongs to that inner wait and is left
        to propagate as itself.

        The pre-wait sample is the price of the classification, and it is paid on every
        checkout: ``get_stats`` is lock-free but copies two dicts. Measured against the
        previous code, interleaved, eight workers over ``SELECT 1`` — the cheapest query
        there is, so the least favourable ratio this has — the whole change costs **+4.6%**
        (101.4 ms against 96.9 ms, median of per-round minima, consistent across rounds), of
        which roughly three points are the sample and the rest this wrapper. Against queries
        costing hundreds of microseconds rather than eighty, the same ~4 us is under a
        percent.

        Kept exact rather than cached behind a refresh interval, and kept as one path rather
        than inlined at each call site: "during this wait" is what makes the verdict worth
        trusting, and a classification duplicated five times is one that drifts.
        """

        pool = self.__require_pool()
        errors_before = self.__connection_errors(pool)
        timeout = self.__acquire_timeout.total_seconds()
        acquiring = True
        # Reset before the body runs: a lazy transaction enters this in its first query's context
        # and exits it in its scope's, and a token resets only in the context that set it.
        deadline = _checkout_deadline.set(asyncio.get_running_loop().time() + timeout)

        try:
            async with pool.connection(timeout=timeout) as conn:
                acquiring = False
                _checkout_deadline.reset(deadline)
                returned = self.__returned_at
                taken = asyncio.get_running_loop().time() if returned is not None else 0.0

                try:
                    yield conn

                except BaseException:
                    # An error vouches for nothing: drop an earlier return, so the next
                    # checkout pings the connection.
                    if returned is not None:
                        returned.pop(conn, None)

                    raise

                # A clean exit vouches for the connection only after a short checkout: one held
                # past the window may have done its last I/O long before it came back.
                if returned is not None:
                    now = asyncio.get_running_loop().time()

                    if now - taken < self.__idle_window:
                        returned[conn] = now

                    else:
                        returned.pop(conn, None)

        except PoolTimeout as error:
            if not acquiring:
                raise

            raise pool_acquire_error(
                connection_errors_before=errors_before,
                connection_errors_after=self.__connection_errors(pool),
                details={"acquire_timeout_s": timeout},
            ) from error

        finally:
            if acquiring:
                _checkout_deadline.reset(deadline)

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """Runs a simple query to check connectivity.

        :returns: A pair ``(message, ok)``. ``ok`` is ``True`` on success.
        """

        try:
            async with self.__acquire_conn() as conn, conn.cursor() as cur:
                await cur.execute("SELECT 1")
                return "ok", True

        except Exception as e:
            return str(e), False

    # ....................... #
    # Context helpers

    def __current_conn(self) -> AsyncConnection | None:
        """Connection bound to the current context, or ``None``.

        Falls through to a materialized lazy scope's connection, which is carried
        on the pending object rather than a context var: it is set during the
        first query (a different context than the ``transaction()`` generator's
        ``__aexit__``), and a context-var token cannot be reset across contexts.
        """

        conn = self.__ctx_conn.get()

        if conn is not None:
            return conn

        pending = self.__ctx_pending.get()

        return pending.conn if pending is not None else None

    # ....................... #

    async def _materialize_pending(self) -> AsyncConnection:
        """Check out the pooled connection and open ``BEGIN`` for a lazy root scope.

        Idempotent: a second call inside the same scope returns the connection
        materialized by the first. Pushes the pool checkout, the option-restore
        callback, the ``BEGIN`` (``conn.transaction()``) and the ``__ctx_conn``
        reset onto the pending scope's exit stack, so they unwind — with the real
        exception, hence rollback on error — when the scope body exits.

        :raises InfrastructureError: if called with no pending root scope.
        """

        pending = self.__ctx_pending.get()

        if pending is None:
            raise exc.internal("No pending transaction to materialize")

        if pending.conn is not None:
            return pending.conn

        # Double-checked lock: concurrent first statements in one scope serialize
        # here so exactly one opens the connection + BEGIN; the rest reuse it.
        async with pending.lock:
            if pending.conn is not None:
                return pending.conn

            conn = await pending.stack.enter_async_context(self._acquire())

            # Apply read_only / isolation as connection attributes before BEGIN
            # (zero round-trips); restore them as the connection returns to the pool.
            if not self._options_are_default(pending.options):
                await self._apply_transaction_options(conn, pending.options)
                pending.stack.push_async_callback(self._restore_transaction_attributes, conn)

            await pending.stack.enter_async_context(conn.transaction())

            # Apply a carried deadline backstop as the first statement after BEGIN — here,
            # at real checkout, so binding it never forced this lazy scope to open early.
            if pending.statement_timeout_ms is not None:
                await conn.execute(
                    sql.SQL("SET LOCAL statement_timeout = {}").format(
                        sql.Literal(pending.statement_timeout_ms)
                    )
                )

            if pending.local_settings:
                await self.__set_local(conn, pending.local_settings)

            # The connection is reachable via __current_conn through the pending
            # object — NOT bound to __ctx_conn here: this runs in the first query's
            # context, and the matching reset would land in the generator's
            # __aexit__ context, which a context-var token forbids.
            pending.conn = conn

            return conn

    # ....................... #

    async def apply_statement_timeout(self, ms: int) -> None:
        """Set ``statement_timeout`` on the current root transaction.

        A lazy root scope that has not materialized carries the value on its pending state
        and applies it right after ``BEGIN`` at first checkout, so the backstop never forces
        an early pool checkout; an eager transaction (or an already-materialized lazy scope)
        sets it now on the live connection.
        """

        pending = self.__ctx_pending.get()

        if pending is not None and pending.conn is None:
            pending.statement_timeout_ms = ms
            return

        await self.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(ms)))

    # ....................... #

    @staticmethod
    async def __set_local(conn: AsyncConnection, values: Mapping[str, str]) -> None:
        """Set *values* transaction-locally on *conn*, in one statement."""

        # With no values this is a bare SELECT, which Postgres accepts.
        calls = sql.SQL(", ").join(
            sql.SQL("set_config({}, {}, true)").format(sql.Placeholder(), sql.Placeholder())
            for _ in values
        )
        params = [part for item in values.items() for part in item]
        await conn.execute(sql.SQL("SELECT {}").format(calls), params)

    # ....................... #

    @staticmethod
    def __canonical(values: Mapping[str, str]) -> dict[str, str]:
        """*values* keyed by lowercase names, as Postgres reads setting names.

        :raises CoreException: ``precondition``, code ``postgres_session_settings_changed``,
            when two names for one setting carry different values.
        """

        canonical: dict[str, str] = {}

        for name, value in values.items():
            if canonical.setdefault(name.lower(), value) != value:
                raise exc.precondition(
                    f"{name.lower()} is given twice with different values; Postgres reads "
                    "setting names ignoring case, so they are one setting.",
                    code="postgres_session_settings_changed",
                )

        return canonical

    # ....................... #

    def __record_identity(self, values: Mapping[str, str]) -> None:
        """Record *values* as the root transaction's identity, or refuse a different one.

        :raises CoreException: ``internal`` outside a transaction; ``precondition``, code
            ``postgres_session_settings_changed``, when a setting already recorded in this
            transaction would take another value.
        """

        identity = self.__ctx_identity.get()

        if identity is None:
            raise exc.internal("Transaction-local settings need an open transaction.")

        changed = sorted(
            name for name, value in values.items() if identity.get(name, value) != value
        )

        if changed:
            raise exc.precondition(
                f"This transaction already runs with other values for {', '.join(changed)}; "
                "one transaction runs as one identity.",
                code="postgres_session_settings_changed",
            )

        identity.update(values)

    # ....................... #

    @asynccontextmanager
    async def local_settings(self, values: Mapping[str, str]) -> AsyncGenerator[None]:
        """Run the body with *values* set transaction-locally before each of its statements.

        Opens a root transaction when none is open, so a statement that would otherwise run
        autocommit carries them too. They are set again before every statement rather than
        trusted from an earlier one: raw SQL may have changed them since, and a rolled-back
        savepoint takes them with it. The first values set in a root transaction are its
        identity; a later scope asking for another value of one of them is refused. A nested
        scope adds its values to the enclosing scope's, which its statements still carry. Names
        are read ignoring case, as Postgres reads them.

        :raises CoreException: ``precondition``, code ``postgres_session_settings_changed``.
        """

        frozen = {**(self.__ctx_local_settings.get() or {}), **self.__canonical(values)}

        async with nullcontext() if self.is_in_transaction() else self.transaction():
            self.__record_identity(frozen)
            token = self.__ctx_local_settings.set(frozen)

            try:
                yield

            finally:
                self.__ctx_local_settings.reset(token)

    # ....................... #

    async def carry_local_settings(self, values: Mapping[str, str]) -> None:
        """Set *values* transaction-locally on the current transaction, once.

        For a transaction manager's root scope, so raw SQL in it sees them. A lazy root that
        has not run a statement carries them to ``BEGIN``, as it does the deadline's timeout.
        They count toward the transaction's identity, as :meth:`local_settings` does.

        Values already carried in this :meth:`transaction` scope, or in one enclosing it, are
        not set again: the identity holds each setting to one value, and the exit of a
        savepoint forgets what was carried inside it, since its rollback reverts them. Each
        transaction starts with nothing carried. On a :meth:`bound_connection` outside a
        transaction scope, they are set on every call. SQL that changes one of them by hand
        is not seen; :meth:`local_settings` sets its values before every statement instead.
        """

        if not values:
            return

        values = self.__canonical(values)
        self.__record_identity(values)
        carried = self.__ctx_carried.get()

        if carried is not None and values.items() <= carried.items():
            return

        pending = self.__ctx_pending.get()
        deferred = False

        if pending is not None and pending.conn is None:
            # Under the materialization lock: a first statement applying the carried values
            # either takes these with them, or has published its connection, set below.
            async with pending.lock:
                deferred = pending.conn is None

                if deferred:
                    pending.local_settings = {**(pending.local_settings or {}), **values}

        if not deferred:
            conn = self.__current_conn()

            if conn is None:
                raise exc.internal("Transaction-local settings need an open transaction.")

            await self.__set_local(conn, values)

        # Values deferred to BEGIN count too: they are set before any statement or savepoint.
        if carried is not None:
            self.__ctx_carried.set({**carried, **values})

    # ....................... #

    @asynccontextmanager
    async def __acquire_conn(self) -> AsyncGenerator[AsyncConnection]:
        """Yields the context-bound connection or a new one from the pool.

        Inside a lazy root scope that has not yet run a statement, materializes
        the pending transaction so the scan rides the scope's own connection.
        """

        conn = self.__current_conn()

        if conn is None and self.__ctx_pending.get() is not None:
            conn = await self._materialize_pending()

        if conn is not None:
            if (values := self.__ctx_local_settings.get()) is not None:
                await self.__set_local(conn, values)

            yield conn
            return

        # Out of transaction, a batched scan commits its own short-lived transaction.
        bypass_read_only_root()

        async with self._acquire() as pooled_conn:
            yield pooled_conn

    # ....................... #

    @asynccontextmanager
    async def _statement_conn(self) -> AsyncGenerator[AsyncConnection]:
        """Yields a connection for a single statement, autocommit when out-of-tx.

        With a context-bound connection (transaction or :meth:`bound_connection`)
        it is yielded as-is — its owner controls commit/rollback. Otherwise a
        pooled connection is checked out and switched to **autocommit** for the
        duration of the statement: psycopg then skips the implicit ``BEGIN``
        and the explicit ``COMMIT``, so an out-of-transaction statement costs
        exactly one server statement instead of ``BEGIN``/statement/``COMMIT``.

        ``set_autocommit`` is pure client-side on an idle connection (verified
        in psycopg's ``_set_autocommit_gen``: it only flips a flag after
        ``_check_intrans_gen``, no SQL) and is independent of the transaction
        attribute machinery — ``read_only`` / ``isolation_level`` only ride the
        composed ``BEGIN``, which ``_start_query`` never emits under
        autocommit. The ``finally`` restore is best-effort (a broken connection
        must not mask the statement's own error); the pool ``reset`` callback
        (:func:`_pool_reset_transaction_attributes`) clears a leaked autocommit
        flag on check-in as the second belt.
        """

        conn = self.__current_conn()

        # Inside a lazy root scope, the first statement materializes the pending
        # transaction and rides its connection (transactional, not autocommit).
        if conn is None and self.__ctx_pending.get() is not None:
            conn = await self._materialize_pending()

        if conn is not None:
            # Inside local_settings: set them before this statement, on its connection.
            if (values := self.__ctx_local_settings.get()) is not None:
                await self.__set_local(conn, values)

            yield conn
            return

        # An autocommit statement commits on its own, outside any open read-only root.
        bypass_read_only_root()

        async with self._acquire() as pooled_conn:
            await pooled_conn.set_autocommit(True)

            try:
                yield pooled_conn

            finally:
                try:
                    if not pooled_conn.closed:
                        await pooled_conn.set_autocommit(False)

                except Exception:
                    logger.warning(
                        "Failed to restore autocommit after out-of-transaction "
                        "statement; the pool reset callback will clear it on "
                        "check-in",
                        exc_info=True,
                    )

    # ....................... #

    @property
    def acquire_timeout(self) -> timedelta:
        """Pool-connection acquire timeout (the value passed to :meth:`initialize`).

        The client-side wait a statement can spend queued before any server-side
        clock starts — latency-bound consumers (rotation targets) validate their
        declared allowances against this."""

        return self.__acquire_timeout

    # ....................... #
    # Transaction API

    def is_in_transaction(self) -> bool:
        """Returns ``True`` if the current context is inside a transaction (including nested).

        Depth-based (logical): a lazy root scope that has opened but not yet run a
        statement — so its connection is not materialized — still counts as in a
        transaction, so the next query materializes the pending scope rather than
        running a stray autocommit statement. Equivalent to the old
        ``depth and conn`` test in eager mode, where a non-zero depth always has a
        bound connection.
        """

        return self.__ctx_depth.get() > 0

    # ....................... #

    @asynccontextmanager
    async def detached(self) -> AsyncGenerator[None]:
        """Scope whose statements never join the ambient transaction.

        Statements inside run out of transaction (pooled autocommit connections) even
        when the calling context has a transaction open or pending — for writes that
        must survive the caller's rollback, such as counter allocation. A
        :meth:`transaction` opened inside the scope starts a fresh root on its own
        connection.
        """

        # Its statements commit outside any open read-only root.
        bypass_read_only_root()
        token_conn = self.__ctx_conn.set(None)
        token_depth = self.__ctx_depth.set(0)
        token_pending = self.__ctx_pending.set(None)
        token_settings = self.__ctx_local_settings.set(None)
        token_identity = self.__ctx_identity.set(None)
        token_carried = self.__ctx_carried.set(None)

        try:
            yield
        finally:
            self.__ctx_conn.reset(token_conn)
            self.__ctx_depth.reset(token_depth)
            self.__ctx_pending.reset(token_pending)
            self.__ctx_local_settings.reset(token_settings)
            self.__ctx_identity.reset(token_identity)
            self.__ctx_carried.reset(token_carried)

    # ....................... #

    async def advisory_xact_lock(self, key: int, *, shared: bool = False) -> None:
        """Take ``pg_advisory_xact_lock`` (or ``_shared``) on *key* in the open transaction.

        Held until the root transaction ends; taken in a nested scope, it belongs to that
        savepoint and goes with its rollback. The wait is bounded as any statement's is: the
        pool's ``lock_timeout`` and ``statement_timeout``, and the operation's deadline where
        it is pushed down.

        :raises CoreException: ``precondition`` (``tx_lock_outside_transaction``) outside a
            transaction, ``precondition`` (``advisory_key_out_of_range``) for a bad key.
        """

        _check_advisory_key(key)
        require_tx_lock_in_transaction(self.is_in_transaction())
        await self.execute(_XACT_LOCK[shared], [key])

    # ....................... #

    @exc_interceptor.asynccontextmanager("postgres.advisory_session_lock")  # type: ignore[untyped-decorator]
    @asynccontextmanager
    async def advisory_session_lock(
        self,
        key: int,
        *,
        shared: bool = False,
    ) -> AsyncGenerator[None]:
        """Hold ``pg_advisory_lock`` (or ``_shared``) on *key* until the scope exits.

        The lock is a session's, so it lives on a pool connection checked out for the scope
        and never bound to the context: statements inside the scope, transactions included,
        run on connections of their own. The pool is one connection short meanwhile. A
        process that dies closes the connection, which frees the lock.

        A wait or an unlock that does not finish cleanly (cancelled, timed out, the
        connection broken) closes the connection rather than returning it to the pool, so a
        lock the server granted anyway is freed with the session and never handed on. The
        wait is bounded by the pool's ``lock_timeout`` and ``statement_timeout`` when they are
        set, and otherwise waits as long as the holder holds.

        Behind a pooler in transaction mode (PgBouncer's ``pool_mode = transaction``) a
        session lock is unsafe: the server session is handed to another client between
        statements. Point the client straight at Postgres, or at a session-mode pool.

        :raises CoreException: ``precondition`` (``advisory_key_out_of_range``) for a bad key.
        """

        _check_advisory_key(key)
        lock, unlock = _SESSION_LOCK[shared]

        async with self._acquire() as conn:
            # Autocommit, so the connection sits idle rather than idle in a transaction.
            await conn.set_autocommit(True)

            try:
                await conn.execute(lock, [key])

            except BaseException:
                await conn.close()
                raise

            try:
                yield

            finally:
                try:
                    await conn.execute(unlock, [key])
                    await conn.set_autocommit(False)

                except BaseException:
                    await conn.close()
                    raise

    # ....................... #

    def query_concurrency_limit(self) -> int:
        """Maximum parallel operations that should each acquire a pool connection.

        Ignored when :meth:`is_in_transaction` is true (work is serialized).
        """

        return self.__max_concurrent_queries

    # ....................... #

    def deadline_pushdown(self) -> DeadlinePushdownPolicy | None:
        return self.__deadline_pushdown

    # ....................... #

    def gather_concurrency_semaphore(self) -> asyncio.Semaphore:
        """Semaphore shared by all coroutines using this client for :func:`gather_db_work`."""

        if self.__gather_sem is None:
            raise exc.internal("Postgres client is not initialized")

        return self.__gather_sem

    # ....................... #

    def require_transaction(self) -> None:
        """Raises :exc:`InfrastructureError` if the current context is not inside a transaction."""

        if not self.is_in_transaction():
            raise exc.internal("Transactional context is required")

    # ....................... #

    @exc_interceptor.asynccontextmanager("postgres.bound_connection")  # type: ignore[untyped-decorator]
    @asynccontextmanager
    async def bound_connection(self) -> AsyncGenerator[AsyncConnection]:
        """Check out one pool connection and bind it as the current context connection.

        While this context is active, query methods and a top-level
        :meth:`transaction` use this connection — the latter runs ``BEGIN`` /
        ``COMMIT`` / ``ROLLBACK`` on it instead of checking out another handle.

        Intended for unit-of-work style composition and tests that must exercise
        the pre-bound connection path of :meth:`transaction`.

        :yields: The checked-out connection.
        :raises InfrastructureError: If a connection is already bound or a
            transaction/savepoint stack is already active.
        """

        if self.__ctx_depth.get() > 0:
            raise exc.internal(
                "Cannot bind a connection while already inside a transaction",
            )

        if self.__current_conn() is not None:
            raise exc.internal("A connection is already bound in this context")

        # The pool commits the connection's statements when it goes back, outside any open
        # read-only root.
        bypass_read_only_root()

        async with self._acquire() as conn:
            token = self.__ctx_conn.set(conn)
            # A statement here opens a transaction the pool commits only when the connection
            # goes back, and a top-level transaction after it is a savepoint inside that one.
            # So the whole binding runs as one identity, not each transaction in it.
            token_identity = self.__ctx_identity.set({})

            try:
                yield conn

            finally:
                self.__ctx_identity.reset(token_identity)
                self.__ctx_conn.reset(token)

    # ....................... #

    @staticmethod
    def _options_are_default(options: PostgresTransactionOptions) -> bool:
        """``True`` when *options* request the defaults (read-write, read committed).

        Default root transactions then touch no connection attributes at all:
        psycopg emits a plain ``BEGIN`` and there is nothing to restore.
        """

        return not options.read_only and options.isolation == "read_committed"

    # ....................... #

    @staticmethod
    async def _apply_transaction_options(
        conn: AsyncConnection,
        options: PostgresTransactionOptions,
    ) -> None:
        """Apply *options* as psycopg connection attributes, **before** ``BEGIN``.

        psycopg composes ``read_only`` / ``isolation_level`` into the ``BEGIN``
        statement itself (``BEGIN [ISOLATION LEVEL …] [READ ONLY]``), so the
        options cost zero extra round-trips — unlike a separate
        ``SET TRANSACTION`` statement inside the transaction. The setters are
        pure client-side while the connection is idle (verified in psycopg's
        ``_set_*_gen`` / ``_check_intrans_gen``: no SQL, they only invalidate
        the cached begin statement) and raise if a transaction is in progress.

        The attributes persist across pool check-ins, so every caller **must**
        restore them via :meth:`_restore_transaction_attributes` in a
        ``finally`` — and the pool's ``reset`` callback
        (:func:`_pool_reset_transaction_attributes`) clears them on check-in as
        a second belt. Nested transactions (savepoints) must never call this:
        options are a root-transaction-only contract.
        """

        await conn.set_isolation_level(isolation_level_enum(options.isolation))

        if options.read_only:
            await conn.set_read_only(True)

    # ....................... #

    @staticmethod
    async def _restore_transaction_attributes(conn: AsyncConnection) -> None:
        """Reset transaction-shaping attributes to defaults after a root transaction.

        Client-side only (no SQL) when the connection is idle; with ``None``
        psycopg falls back to a plain ``BEGIN`` for subsequent transactions.
        Best-effort: if the connection is broken or unexpectedly still in a
        transaction the setters raise — swallow it (the original error from the
        transaction body must win) and rely on the pool ``reset`` callback /
        connection discard to prevent any leak.
        """

        try:
            await conn.set_isolation_level(None)
            await conn.set_read_only(None)

        except Exception:
            logger.warning(
                "Failed to restore transaction attributes; "
                "the pool reset callback will clear them on check-in",
                exc_info=True,
            )

    # ....................... #

    @exc_interceptor.asynccontextmanager("postgres.transaction")  # type: ignore[untyped-decorator]
    @asynccontextmanager
    async def transaction(
        self,
        *,
        options: PostgresTransactionOptions | None = None,
    ) -> AsyncGenerator[AsyncConnection | None]:
        """Enters a transaction (or nested savepoint), yielding the connection.

        Nested calls use savepoints; the top-level call uses psycopg's
        :meth:`~psycopg.AsyncConnection.transaction`. If a connection is already
        bound in context (e.g. tests or UoW), that connection is used for the
        top-level transaction instead of acquiring a new one.

        With ``lazy_transaction`` enabled, a root scope acquires no pool
        connection until the first query (see :meth:`_materialize_pending`); the
        context manager then yields ``None`` until that point, so callers must run
        work through the client's query methods rather than the yielded handle.

        :param options: Isolation level and read-only mode. All keys optional.
        :yields: The connection to use for the transaction, or ``None`` for a lazy
            root scope before its first query.
        """

        depth = self.__ctx_depth.get()
        parent_conn = self.__current_conn()

        options = options if options is not None else PostgresTransactionOptions()

        # A nested scope opened inside a lazy root that has not run a statement
        # yet must materialize the root first — a savepoint needs a real BEGIN.
        if depth > 0 and parent_conn is None and self.__ctx_pending.get() is not None:
            parent_conn = await self._materialize_pending()

        if depth > 0 and parent_conn is not None:
            sp_name = f"fz_sp_{depth}_{uuid4().hex[:12]}"
            token_depth = self.__ctx_depth.set(depth + 1)
            # What the enclosing scopes carried still holds inside the savepoint and after it.
            token_carried = self.__ctx_carried.set(self.__ctx_carried.get())

            try:
                async with parent_conn.transaction(savepoint_name=sp_name):
                    yield parent_conn

            except Exception:
                logger.exception(
                    "Error in nested transaction, rolling back to savepoint '%s'",
                    sp_name,
                )
                raise

            finally:
                self.__ctx_carried.reset(token_carried)
                self.__ctx_depth.reset(token_depth)

            return

        # A write-capable root commits on its own, outside any open read-only root.
        if not options.read_only:
            bypass_read_only_root()

        # Non-default options are applied as connection attributes before BEGIN
        # (zero extra round-trips) and must be restored in the finally of the
        # SAME top-level path that set them; default options touch nothing.
        apply_options = not self._options_are_default(options)

        # If a connection is already bound in the context (e.g., tests / UoW),
        # run the top-level transaction on it instead of acquiring a new one.
        if depth == 0 and parent_conn is not None:
            token_depth = self.__ctx_depth.set(1)
            token_carried = self.__ctx_carried.set({})

            try:
                if apply_options:
                    await self._apply_transaction_options(parent_conn, options)

                async with parent_conn.transaction():
                    yield parent_conn

            except Exception:
                logger.exception("Error in top-level transaction, rolling back")
                raise

            finally:
                if apply_options:
                    await self._restore_transaction_attributes(parent_conn)

                self.__ctx_carried.reset(token_carried)
                self.__ctx_depth.reset(token_depth)

            return

        # Lazy root: register the scope but acquire nothing. The first query (or a
        # nested scope) materializes the connection + BEGIN via the exit stack,
        # which unwinds with the real exception on body exit — so an error after
        # materialization rolls back, and a scope that never queried holds nothing.
        if self.__lazy_tx:
            pending = _PendingTx(options=options, stack=AsyncExitStack())
            token_pending = self.__ctx_pending.set(pending)
            token_depth = self.__ctx_depth.set(1)
            token_identity = self.__ctx_identity.set({})
            token_carried = self.__ctx_carried.set({})

            try:
                async with pending.stack:
                    yield None

            except Exception:
                logger.exception("Error in transaction, rolling back")
                raise

            finally:
                self.__ctx_carried.reset(token_carried)
                self.__ctx_identity.reset(token_identity)
                self.__ctx_depth.reset(token_depth)
                self.__ctx_pending.reset(token_pending)

            return

        async with self._acquire() as conn:
            token_conn = self.__ctx_conn.set(conn)
            token_depth = self.__ctx_depth.set(1)
            token_identity = self.__ctx_identity.set({})
            token_carried = self.__ctx_carried.set({})

            try:
                if apply_options:
                    await self._apply_transaction_options(conn, options)

                async with conn.transaction():
                    yield conn

            except Exception:
                logger.exception("Error in transaction, rolling back")
                raise

            finally:
                if apply_options:
                    await self._restore_transaction_attributes(conn)

                self.__ctx_carried.reset(token_carried)
                self.__ctx_identity.reset(token_identity)
                self.__ctx_depth.reset(token_depth)
                self.__ctx_conn.reset(token_conn)

    # ....................... #
    # Query API

    @staticmethod
    def _rows_to_dicts(
        description: Sequence[Column] | None,
        rows: Sequence[Sequence[Any]],
    ) -> list[JsonDict]:
        """Builds a list of column-keyed dicts from cursor description and rows."""

        cols = tuple(d.name for d in description) if description else ()

        return [dict(zip(cols, row, strict=False)) for row in rows]

    # ....................... #

    @staticmethod
    def _row_to_dict(
        description: Sequence[Column] | None,
        row: Sequence[Any],
    ) -> JsonDict:
        """Builds a single column-keyed dict from cursor description and a row."""

        cols = tuple(d.name for d in description) if description else ()

        return dict(zip(cols, row, strict=False))

    # ....................... #

    @overload
    async def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: Literal[False] = False,
    ) -> None: ...

    @overload
    async def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: Literal[True],
    ) -> int: ...

    @exc_interceptor.coroutine("postgres.execute")  # type: ignore[untyped-decorator]
    async def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: bool = False,
    ) -> int | None:
        """Executes a statement.

        When not inside a transaction, runs in autocommit mode (one server
        statement, no ``BEGIN``/``COMMIT``). Optionally returns the affected
        row count.

        :param query: SQL query or statement.
        :param params: Query parameters.
        :param return_rowcount: If ``True``, return :attr:`cursor.rowcount`.
        :returns: Row count when ``return_rowcount`` is ``True``, else ``None``.
        """

        async with self._statement_conn() as conn:
            async with conn.cursor() as cur:
                await cur.execute(query, params)

                rowcount = cur.rowcount

            if return_rowcount:
                return rowcount

            return None

    # ....................... #

    @exc_interceptor.coroutine("postgres.execute_many")  # type: ignore[untyped-decorator]
    async def execute_many(
        self,
        query: QueryNoTemplate,
        params: Sequence[Params],
    ) -> None:
        """Executes the same statement for each parameter set.

        When not inside a transaction, runs in autocommit mode: each execution
        commits on its own. Wrap the call in :meth:`transaction` when the batch
        must be atomic.
        """

        async with self._statement_conn() as conn, conn.cursor() as cur:
            await cur.executemany(query, params)

    # ....................... #

    async def copy_rows(
        self,
        target: tuple[str, str],
        columns: Sequence[str],
        rows: Iterable[Sequence[Any]] | AsyncIterable[Sequence[Any]],
        *,
        binary: bool = False,
        column_types: Sequence[str] | None = None,
    ) -> int:
        """Bulk-loads *rows* into ``(schema, table)`` through ``COPY … FROM STDIN``.

        ``COPY`` has no bind-parameter ceiling, which is what makes it the engine's bulk
        path: a multi-VALUES ``INSERT`` tops out at 65 535 parameters, so ~6 columns puts
        10k rows near the limit, while this is bounded only by time.

        **Identifiers are composed, never formatted.** ``target`` is a ``(schema, table)``
        tuple rather than a string precisely so it cannot arrive pre-joined from an
        f-string; both it and ``columns`` go through :class:`psycopg.sql.Identifier`, the
        same discipline the tenant provisioner uses for ``CREATE SCHEMA``.

        **Memory is bounded by construction.** ``rows`` may be an async iterator and is
        driven row by row, so a pipeline can stream decode → transform → copy without ever
        holding the dataset.

        **Text format by default, binary opt-in.** Text lets psycopg adapt and the server
        cast, which is forgiving about ``int4``-vs-``int8``-grade mismatches — the right
        default for runtime-created tables whose exact column types the caller may not own.
        ``binary=True`` with ``column_types`` is the fast path for callers who control both
        sides, and a mismatch there fails loudly rather than coercing.

        **All-or-nothing, and that is deliberate.** One bad row aborts the whole ``COPY``;
        there is no skip-bad-rows mode and there will not be one, because silently dropping
        rows is the failure this framework exists to prevent. Data errors surface as
        ``copy_row_invalid`` carrying the server's line (and column) so a rejected row in a
        million is locatable.

        **Transactions and tenure.** Inside :meth:`transaction` the copy joins the caller's
        transaction and a rollback removes every row; standalone it follows the client's
        autocommit convention. It holds its connection for the full load, so under the
        single-connection-in-flight rule a long copy serializes with its neighbours exactly
        like any other long statement.

        **Errors never carry the payload.** Unlike its siblings this method maps failures
        itself rather than through the argument-binding decorator, because that decorator
        sanitizes and attaches every bound argument — which here is the whole dataset. A
        failed 10⁶-row load would put 10⁶ rows of user data into an exception and from
        there into the logs. Details name the target and the failing line instead.

        :param target: ``(schema, table)`` to load into.
        :param columns: Target columns, in the order each row supplies them.
        :param rows: Row tuples, sync or async iterable.
        :param binary: Use ``FORMAT BINARY`` instead of text.
        :param column_types: Postgres type names for binary mode, one per column.
        :returns: The server-reported row count.
        """

        statement, names, json_columns = _prepare_copy(
            target,
            columns,
            binary=binary,
            column_types=column_types,
        )

        # Bounded by construction: names the load, never a value from it.
        details = {
            "schema": target[0],
            "table": target[1],
            "columns": names,
            "binary": binary,
        }

        try:
            async with self._statement_conn() as conn, conn.cursor() as cur:
                async with cur.copy(statement) as copy:
                    if column_types is not None:
                        copy.set_types(list(column_types))

                    if isinstance(rows, AsyncIterable):
                        async for row in rows:
                            _reject_json_text(row, json_columns, names)
                            await copy.write_row(row)

                    else:
                        for row in rows:
                            _reject_json_text(row, json_columns, names)
                            await copy.write_row(row)

                return cur.rowcount

        # `Exception`, not `BaseException`, and that is load-bearing: the shared interceptor
        # also passes `CancelledError` / `GeneratorExit` / `KeyboardInterrupt` / `SystemExit`
        # through untouched, and all of them are BaseExceptions this arm therefore never
        # sees. Widening it would start mapping a cancelled copy into an infrastructure
        # error and swallow the cancellation.
        except CoreException:
            raise

        except Exception as error:
            mapped = copy_data_error(error, binary=binary)

            if mapped is not None:
                # The server's message quotes the rejected value: for the server, not a client.
                mapped.expose_details = False
                raise mapped from error

            reraise_mapped(
                exc_interceptor.mapper, error, site="postgres.copy_rows", details=details
            )

    # ....................... #

    @overload
    async def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["dict"] = "dict",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> list[JsonDict]: ...

    @overload
    async def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["tuple"] = "tuple",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> list[tuple[Any, ...]]: ...

    @exc_interceptor.coroutine("postgres.fetch_all")  # type: ignore[untyped-decorator]
    async def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: RowFactory = "dict",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> list[JsonDict] | list[tuple[Any, ...]]:
        """Executes a query and returns all rows.

        Row format follows ``row_factory``. When not inside a transaction, the
        query runs in autocommit mode; ``commit`` is accepted for API symmetry
        only and has no effect (out-of-transaction statements always commit).

        :param query: SQL query.
        :param params: Query parameters.
        :param row_factory: ``\"dict\"`` or ``\"tuple\"`` row format.
        :param commit: Accepted for API symmetry; no effect.
        :param prepare: As psycopg's ``execute``: ``None`` prepares a statement once the
            connection has run it often enough, ``False`` never does, so Postgres plans it
            with its parameters each time instead of reusing a plan made for any.
        :returns: List of rows as dicts or tuples.
        """

        _ = commit

        async with self._statement_conn() as conn:
            async with conn.cursor() as cur:
                await cur.execute(query, params, prepare=prepare)

                rows = await cur.fetchall()
                res: list[JsonDict] | list[tuple[Any, ...]]

                if row_factory == "tuple":
                    res = list(rows)

                else:
                    res = self._rows_to_dicts(cur.description, rows)

            return res

    # ....................... #

    @exc_interceptor.coroutine("postgres.fetch_all_scoped")  # type: ignore[untyped-decorator]
    async def fetch_all_scoped(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        statement_timeout: timedelta | None = None,
        search_path: str | None = None,
    ) -> list[JsonDict]:
        """Return all rows of *query* under a transaction-local ``statement_timeout`` and
        ``search_path``. The timeout only lowers the one in force.

        Out of any transaction the settings and the query go in one pipeline: one implicit
        transaction, one round trip, and the settings end with it. Inside a transaction they
        run in a savepoint, set and captured by one statement and restored after the query.
        """

        settings = local_settings_statement(
            statement_timeout=statement_timeout,
            search_path=search_path,
        )

        if settings is None:
            return await self.fetch_all(query, params)

        at_root = self.__ctx_depth.get() == 0 and self.__current_conn() is None

        if at_root and capabilities.has_pipeline():
            async with self._statement_conn() as conn:
                try:
                    async with conn.cursor() as cur:
                        # Autocommit: statements before the pipeline's one Sync share an
                        # implicit transaction, so the local settings bound the query and end
                        # with it.
                        async with conn.pipeline():
                            await cur.execute(settings)
                            await cur.execute(query, params)

                        return self._rows_to_dicts(cur.description, await cur.fetchall())

                except Exception:
                    # A server error (a statement_timeout among them) is synced and rolled back
                    # by the pipeline's exit, and the connection is reusable. Anything else
                    # left it in a state nobody can vouch for: the pool replaces it.
                    if not _left_clean(conn):
                        await conn.close()

                    raise

                except BaseException:
                    # A cancel can land mid-sync, and psycopg drains only while ACTIVE.
                    await conn.close()
                    raise

        in_caller_transaction = self.is_in_transaction()

        async with (
            self.transaction(),
            scoped_local_settings(
                self,
                statement_timeout=statement_timeout,
                search_path=search_path,
                restore=in_caller_transaction,
            ),
        ):
            return await self.fetch_all(query, params)

    # ....................... #

    @exc_interceptor.asyncgenerator("postgres.fetch_all_batched")  # type: ignore[untyped-decorator]
    async def fetch_all_batched(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        batch_size: int = 2000,
        row_factory: RowFactory = "dict",
        commit: bool = False,
        local_settings: Mapping[str, str] | None = None,
        before: Callable[[], Awaitable[object]] | None = None,
    ) -> AsyncGenerator[list[JsonDict] | list[tuple[Any, ...]]]:
        """Execute *query* and yield row chunks of at most *batch_size* rows.

        Uses a **server-side (named) cursor** so the database streams rows in
        ``FETCH FORWARD`` batches and the full result set is never buffered
        client-side — client memory stays bounded regardless of result size (a
        plain cursor would have libpq buffer every row before the first chunk).

        Server-side cursors require an open transaction: an existing context
        transaction (see :meth:`transaction`) is reused, otherwise a short-lived
        transaction wraps the scan. ``commit`` is accepted for API symmetry only and
        has **no effect** here — the scan always runs inside (and is committed by) the
        reused or wrapping transaction; a reused context transaction's owner controls
        its own commit/rollback as before.

        *local_settings* are set transaction-locally before the ``DECLARE`` and before every
        ``FETCH``, passed rather than read from :meth:`local_settings`, whose context a
        generator cannot own: a consumer that stops early would close it in another context.
        An enclosing :meth:`local_settings` scope's values, read when the scan starts, are set
        with them. In a caller's transaction, or on a bound connection, they count toward its
        identity.

        *before* is awaited before the first statement, inside the call: on a routed client,
        inside the tenant client's scope, so whatever it runs goes to the client the scan uses.
        """

        if batch_size < 1:
            msg = "batch_size must be >= 1"
            raise ValueError(msg)

        _ = commit

        if before is not None:
            await before()

        # Merged with the enclosing scope's and copied once: the identity recorded is then the
        # values every FETCH sets, as the scope sets them before each of its statements.
        local_settings = {
            **(self.__ctx_local_settings.get() or {}),
            **self.__canonical(local_settings or {}),
        }

        # A server-side cursor needs a transaction. Reuse an active context
        # transaction (its owner controls commit/rollback); otherwise scope a
        # short-lived one to the scan. The cursor loop is inlined here — and not
        # delegated to a sub-generator — so that on early termination the ``yield``
        # shares a frame with the ``async with`` blocks and the cursor ``CLOSE`` /
        # transaction unwind run promptly, leaving the connection clean.
        # A bound connection holds an identity with no logical transaction open: its first
        # statement began the transaction its later scans run in, as savepoints.
        if local_settings and self.__ctx_identity.get() is not None:
            self.__record_identity(local_settings)

        async with self.__acquire_conn() as conn:
            tx_cm: AbstractAsyncContextManager[Any] = (
                nullcontext() if self.is_in_transaction() else conn.transaction()
            )

            async with tx_cm:
                name = f"forze_stream_{uuid4().hex}"

                async with conn.cursor(name=name) as cur:
                    if local_settings:
                        await self.__set_local(conn, local_settings)

                    await cur.execute(query, params)

                    while True:
                        if local_settings:
                            await self.__set_local(conn, local_settings)

                        chunk = await cur.fetchmany(batch_size)

                        if not chunk:
                            break

                        if row_factory == "tuple":
                            yield list(chunk)

                        else:
                            yield self._rows_to_dicts(cur.description, chunk)

    # ....................... #

    @overload
    async def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["dict"] = "dict",
        commit: bool = False,
    ) -> JsonDict | None: ...

    @overload
    async def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["tuple"] = "tuple",
        commit: bool = False,
    ) -> tuple[Any, ...] | None: ...

    @exc_interceptor.coroutine("postgres.fetch_one")  # type: ignore[untyped-decorator]
    async def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: RowFactory = "dict",
        commit: bool = False,
    ) -> JsonDict | tuple[Any, ...] | None:
        """Executes a query and returns the first row.

        Returns ``None`` when no rows match. When not inside a transaction,
        the query runs in autocommit mode; ``commit`` is accepted for API
        symmetry only and has no effect (out-of-transaction statements always
        commit).

        :param query: SQL query.
        :param params: Query parameters.
        :param row_factory: ``\"dict\"`` or ``\"tuple\"`` row format.
        :param commit: Accepted for API symmetry; no effect.
        :returns: First row as dict or tuple, or ``None``.
        """

        _ = commit

        async with self._statement_conn() as conn:
            async with conn.cursor() as cur:
                await cur.execute(query, params)

                row = await cur.fetchone()
                res: JsonDict | tuple[Any, ...] | None

                if row is None:
                    res = None

                elif row_factory == "tuple":
                    res = tuple(row)

                else:
                    res = self._row_to_dict(cur.description, row)

            return res

    # ....................... #

    @exc_interceptor.coroutine("postgres.fetch_value")  # type: ignore[untyped-decorator]
    async def fetch_value(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        default: Any = None,
    ) -> Any:
        """Executes a query and returns the first column of the first row.

        Returns ``default`` when no rows match. When not inside a transaction,
        the query runs in autocommit mode.

        :param query: SQL query.
        :param params: Query parameters.
        :param default: Value returned when the result set is empty.
        :returns: First column value or ``default``.
        """

        async with self._statement_conn() as conn, conn.cursor() as cur:
            await cur.execute(query, params)

            row = await cur.fetchone()

            if not row:
                return default

            return row[0]
