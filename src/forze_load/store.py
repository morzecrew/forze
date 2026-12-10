"""The store's half of a run: what Postgres did per call, read from Postgres itself.

``/metrics`` says what the app reports; it cannot say that a list now runs eleven
statements a call where it ran three. :class:`PostgresStore` names a database the run
reads around each step or window: statement counts and execution time from
``pg_stat_statements``, WAL from the current LSN, and the outbox's backlog. A piece the
database cannot answer is left out with a note, never guessed.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Final, Self

import attrs

from forze.base.exceptions import exc
from forze.base.primitives import str_tuple

from .auth import read_env

if TYPE_CHECKING:
    from psycopg import AsyncConnection

# ----------------------- #

# The sampler's own queries are left out by their query ids: pg_stat_statements strips
# comments, so a marker in the text would not survive.
_STATEMENTS: Final = """SELECT coalesce(sum(calls), 0)::bigint, coalesce(sum(total_exec_time), 0)::float8,
       (SELECT dealloc FROM pg_stat_statements_info),
       (SELECT stats_reset::text FROM pg_stat_statements_info)
  FROM pg_stat_statements
 WHERE toplevel
   AND dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
   AND queryid <> ALL(%s::bigint[])"""

_WAL: Final = "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint"

_EXISTS: Final = "SELECT to_regclass(%s) IS NOT NULL"

_BACKLOG: Final = (
    "SELECT count(*), extract(epoch FROM now() - min(created_at))::float8 "
    "FROM {} WHERE status IN ('pending', 'processing')"
)


# ....................... #


@attrs.frozen
class PostgresStore:
    """A Postgres database a run reads beside the app, around each step or window.

    The DSN comes from an environment variable, as credentials do, and is never written
    to the run file. A role with ``pg_read_all_stats`` reads every role's statements.
    """

    dsn_env: str
    """Environment variable holding the database's DSN."""

    outbox: Sequence[str] = attrs.field(default=("outbox",), converter=str_tuple)
    """Outbox tables whose undelivered rows each step reports, ``schema.table`` or a name
    on the search path. A table that does not exist, or that the role cannot read, is
    skipped with a note."""


@attrs.frozen
class Snapshot:
    """The database's counters at one instant; ``None`` where it could not answer."""

    statements: int | None = None
    exec_ms: float | None = None
    dealloc: int | None = None
    reset_at: str | None = None
    wal_bytes: int | None = None
    outbox: Mapping[str, Mapping[str, Any]] = attrs.field(factory=dict)
    error: str | None = None
    late: bool = False
    """The read waited for the one before it, so its counters are from after the instant
    it was asked for, and it does not mark that instant."""


# ....................... #


class StoreSampler:
    """One connection to the store, read at each step's or window's edges."""

    def __init__(self, store: PostgresStore, *, timeout_s: float = 10.0) -> None:
        self.store = store
        self.timeout_s = timeout_s
        """How long the start, or one snapshot, may wait for the database."""

        self._dsn = ""
        self._conn: AsyncConnection[Any] | None = None
        self._statements = False
        self._wal = False
        self._outbox: list[str] = []
        self._own: list[int] = []
        self._lock = asyncio.Lock()
        self._reads = 0
        self.notes: list[str] = []

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._drop()

    async def open(self) -> dict[str, Any]:
        """Connect and find out what the database can answer; return the meta record.

        :raises CoreException: ``configuration`` — ``load_credential_missing`` when the DSN
            variable is not set, ``load_store_driver_missing`` without ``psycopg`` (the
            ``postgres`` extra), ``load_store_unavailable`` when the database refuses the
            connection or does not answer within :attr:`timeout_s`.
        """

        self._dsn = read_env(self.store.dsn_env)

        try:
            import psycopg  # noqa: F401

        except ImportError as error:
            raise exc.configuration(
                "LoadPlan.store reads Postgres through psycopg: install the postgres extra",
                code="load_store_driver_missing",
            ) from error

        try:
            async with asyncio.timeout(self.timeout_s):
                return await self._open()

        except Exception as error:
            await self._drop()

            # The driver's message can carry the DSN's host and user: say only what failed.
            raise exc.configuration(
                f"The store in {self.store.dsn_env} cannot be read: {_kind(error)}",
                code="load_store_unavailable",
            ) from error

    async def _open(self) -> dict[str, Any]:
        await self._connect()
        self._wal = await self._probe(_WAL, None, "WAL position")

        for table in self.store.outbox:
            row = await self._one(_EXISTS, (table,))

            if row is None or not row[0]:
                self.notes.append(f"outbox table {table!r} not found")

            # A role may see the table without the right to read it: skip it, keep the rest.
            elif await self._probe(_backlog(table), None, f"outbox table {table!r}"):
                self._outbox.append(table)

        self._statements = await self._probe(_STATEMENTS, ([],), "pg_stat_statements")

        if self._statements:
            own: list[tuple[Any, Sequence[Any] | None]] = [(_STATEMENTS, ([],))]
            own += [(_WAL, None)] if self._wal else []
            own += [(_backlog(table), None) for table in self._outbox]
            self._own = [
                qid
                for query, params in own
                if (qid := await self._query_id(query, params)) is not None
            ]

        return {
            "statements": self._statements,
            "wal": self._wal,
            "outbox": list(self._outbox),
            "notes": list(self.notes),
        }

    async def snapshot(self) -> Snapshot:
        """Read the counters now. A failure is recorded in the snapshot, never raised.

        A soak's window edges can overlap when a read is slower than a window, and the one
        connection takes one read at a time. A read that starts while another is still
        outstanding is marked :attr:`Snapshot.late`. The wait and the read each take at most
        :attr:`timeout_s`.
        """

        # Counted, not read off the lock: a released lock reads free before its next waiter
        # resumes, and a read starting then would queue behind that waiter unmarked.
        late = self._reads > 0
        self._reads += 1

        try:
            return await self._read(late=late)

        finally:
            self._reads -= 1

    async def _read(self, *, late: bool) -> Snapshot:
        try:
            async with asyncio.timeout(self.timeout_s):
                await self._lock.acquire()

        except TimeoutError as error:
            # Still the other read's connection: only the read that holds it may drop it.
            return Snapshot(error=_kind(error), late=True)

        try:
            # A read blocked behind a table lock, or a silent network, must not hold the run.
            async with asyncio.timeout(self.timeout_s):
                snapshot = await self._snapshot()

        except TimeoutError as error:
            await self._drop()

            return Snapshot(error=_kind(error))

        finally:
            self._lock.release()

        return attrs.evolve(snapshot, late=True) if late else snapshot

    async def _snapshot(self) -> Snapshot:
        try:
            if self._conn is None or self._conn.closed:
                await self._connect()

            statements = exec_ms = dealloc = reset_at = wal = None

            if self._statements and (row := await self._one(_STATEMENTS, (self._own,))):
                statements, exec_ms, dealloc, reset_at = int(row[0]), float(row[1]), row[2], row[3]

            if self._wal and (row := await self._one(_WAL)) is not None:
                wal = int(row[0])

            outbox: dict[str, Mapping[str, Any]] = {}

            for table in self._outbox:
                row = await self._one(_backlog(table))

                if row is not None:
                    age = None if row[1] is None else round(max(float(row[1]), 0.0), 3)
                    outbox[table] = {"backlog": int(row[0]), "oldest_s": age}

        except Exception as error:
            # A lost connection is reopened at the next snapshot; this one is recorded.
            await self._drop()

            return Snapshot(error=_kind(error))

        return Snapshot(
            statements=statements,
            exec_ms=exec_ms,
            dealloc=None if dealloc is None else int(dealloc),
            reset_at=reset_at,
            wal_bytes=wal,
            outbox=outbox,
        )

    # ....................... #

    async def _connect(self) -> None:
        import psycopg

        self._conn = await psycopg.AsyncConnection.connect(
            self._dsn, autocommit=True, application_name="forze_load"
        )

    async def _drop(self) -> None:
        conn, self._conn = self._conn, None

        if conn is not None and not conn.closed:
            # Closing a connection already lost can fail; there is nothing left to release.
            with contextlib.suppress(Exception):
                await conn.close()

    async def _one(self, query: Any, params: Sequence[Any] | None = None) -> Any:
        if self._conn is None:  # open and snapshot connect first
            raise exc.internal("The store sampler read before it connected")

        cursor = await self._conn.execute(query, params)

        return await cursor.fetchone()

    async def _probe(self, query: Any, params: Sequence[Any] | None, what: str) -> bool:
        """Whether *query* answers; a refusal becomes a note, not a failed run."""

        try:
            await self._one(query, params)

        except Exception as error:
            self.notes.append(f"{what} not read: {_kind(error)}")

            return False

        return True

    async def _query_id(self, query: Any, params: Sequence[Any] | None) -> int | None:
        """The id pg_stat_statements files *query* under, read from its plan, not run."""

        from psycopg import sql

        statement = query if isinstance(query, sql.Composable) else sql.SQL(query)
        row = await self._one(
            sql.SQL("EXPLAIN (VERBOSE, FORMAT JSON) {}").format(statement), params
        )
        qid = row[0][0].get("Query Identifier") if row else None

        return None if qid is None else int(qid)


# ....................... #


def store_record(before: Snapshot, after: Snapshot, calls: int) -> dict[str, Any]:
    """A step's or window's ``store`` field: what the database did between two snapshots,
    per call the run finished in that window, and the outbox at the window's end."""

    error = after.error or before.error

    if error is not None:
        return {"error": error}

    record: dict[str, Any] = {
        "statements_per_call": None,
        "db_ms_per_call": None,
        "wal_kb_per_1k_calls": None,
    }

    # A late read spans more, or less, than the window whose calls it would be divided by.
    if before.late or after.late:
        record["note"] = "a read at this window's edge was late, behind the one before it"

    elif before.statements is not None and after.statements is not None and calls > 0:
        # An entry evicted or reset between the two reads takes its counts with it: the
        # sums no longer describe the window, so they are withheld rather than understated.
        # A reset is caught by its time, since enough work after it can pass the old total.
        if (
            before.dealloc != after.dealloc
            or before.reset_at != after.reset_at
            or after.statements < before.statements
        ):
            record["note"] = "pg_stat_statements evicted or reset entries in this window"

        # Unrounded: a gate compares shares, and rounding a small rate to zero would turn
        # a few percent more work into a rise from zero. `compare` rounds for display.
        else:
            record["statements_per_call"] = (after.statements - before.statements) / calls
            record["db_ms_per_call"] = ((after.exec_ms or 0.0) - (before.exec_ms or 0.0)) / calls

    late = before.late or after.late

    if not late and before.wal_bytes is not None and after.wal_bytes is not None and calls > 0:
        record["wal_kb_per_1k_calls"] = (after.wal_bytes - before.wal_bytes) / 1024 * 1000 / calls

    if after.outbox:
        record["outbox"] = dict(after.outbox)

    return record


def _backlog(table: str) -> Any:
    from psycopg import sql

    return sql.SQL(_BACKLOG).format(sql.Identifier(*table.split(".")))


def _kind(error: BaseException) -> str:
    """The error's class and SQLSTATE, never its message: it can name a host or a user."""

    state = getattr(error, "sqlstate", None)

    return f"{type(error).__name__}" + (f" ({state})" if state else "")
