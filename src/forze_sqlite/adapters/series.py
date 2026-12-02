"""A series' rows in one SQLite file, which is set aside whole when it does not open."""

import os
import sqlite3
import stat
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Final, final

import attrs

from forze.application.contracts.series import SERIES_STORE_UNAVAILABLE_CODE
from forze.application.integrations.series import SeriesStoreState
from forze.base.exceptions import exc
from forze.base.logging import Logger
from forze.base.primitives import utcnow, uuid4

if TYPE_CHECKING:
    from ..kernel.client import SqliteClient

# ----------------------- #

_logger = Logger("sqlite.series")

_SCHEMA: Final = (
    """CREATE TABLE IF NOT EXISTS series_rows (
        tier INTEGER NOT NULL,
        at   INTEGER NOT NULL,
        blob BLOB    NOT NULL,
        PRIMARY KEY (tier, at)
    ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS series_quarantine (
        tier     INTEGER NOT NULL,
        at       INTEGER NOT NULL,
        blob     BLOB    NOT NULL,
        code     TEXT    NOT NULL,
        moved_at INTEGER NOT NULL,
        PRIMARY KEY (tier, at)
    ) WITHOUT ROWID""",
)

# ....................... #


def _failed(error: sqlite3.Error | OSError) -> Exception:
    return exc.infrastructure(
        f"SQLite series store failed: {error}",
        code="sqlite_series_failed",
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class SqliteSeriesFile:
    """Rows ``(tier, at, blob)`` of one series in :attr:`path`, created ``0600``.

    Every method runs its statements on the client's worker thread, each in a transaction of
    its own. A file that is not a database, or fails ``PRAGMA quick_check``, is reported by
    :meth:`verify`, and :meth:`set_aside` renames it, and any journal with it, to a unique
    ``<name>.db.unreadable-<unix time>-<random>``, never deleting either.
    """

    client: "SqliteClient"
    path: Path
    state: SeriesStoreState = attrs.field(factory=SeriesStoreState)

    _conn: sqlite3.Connection | None = attrs.field(default=None, init=False, repr=False)

    # ....................... #

    def _connection(self) -> sqlite3.Connection:
        if self._conn is None:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            # Created 0600 before SQLite opens it, so the file is never readable by others, and
            # never through a symlink, which could point the series' writes at another file.
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)

            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise exc.configuration(
                        f"SQLite store {self.path} is not a regular file",
                        code="sqlite_store_not_a_file",
                    )

            finally:
                os.close(fd)

            conn = sqlite3.connect(self.path, isolation_level=None)

            try:
                with conn:
                    for statement in _SCHEMA:
                        conn.execute(statement)

            except sqlite3.Error:
                conn.close()
                raise

            self._conn = conn

        return self._conn

    # ....................... #

    async def _run[T](self, call: Callable[[sqlite3.Connection], T]) -> T:
        def guarded() -> T:
            try:
                return call(self._connection())

            except (sqlite3.Error, OSError) as error:
                raise _failed(error) from error

        return await self.client.run(guarded)

    # ....................... #

    def close_sync(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    # ....................... #

    async def verify(self) -> str | None:
        def check() -> str | None:
            try:
                conn = self._connection()
                result = conn.execute("PRAGMA quick_check").fetchone()[0]

            except (sqlite3.OperationalError, OSError) as error:  # locked or unreachable
                raise _failed(error) from error

            except sqlite3.DatabaseError as error:  # not a database, or malformed
                self.close_sync()
                return str(error)

            return None if result == "ok" else str(result)

        return await self.client.run(check)

    # ....................... #

    async def set_aside(self, reason: str) -> None:
        def move() -> None:
            self.close_sync()
            # Unique, so a second set-aside never replaces the first one's file.
            stamp = f"{int(utcnow().timestamp())}-{uuid4().hex[:12]}"
            aside = self.path.with_name(f"{self.path.name}.unreadable-{stamp}")
            journal = self.path.with_name(f"{self.path.name}-journal")

            try:
                if self.path.exists():
                    self.path.rename(aside)

                # A hot journal may hold the pages that recover the file: it goes with it.
                if journal.exists():
                    journal.rename(aside.with_name(f"{aside.name}-journal"))

                self._connection()

            except (OSError, sqlite3.Error) as error:
                self.close_sync()
                raise exc.unavailable(
                    "The series store does not open and cannot be set aside",
                    code=SERIES_STORE_UNAVAILABLE_CODE,
                    details={"path": str(self.path), "error": str(error)},
                ) from error

            _logger.warning(
                "Series store set aside",
                path=str(self.path),
                aside=str(aside),
                reason=reason,
            )

        await self.client.run(move)

    # ....................... #

    async def get(self, tier: int, at: int) -> bytes | None:
        def call(conn: sqlite3.Connection) -> bytes | None:
            row = conn.execute(
                "SELECT blob FROM series_rows WHERE tier = ? AND at = ?", (tier, at)
            ).fetchone()

            return None if row is None else bytes(row[0])

        return await self._run(call)

    # ....................... #

    async def insert(self, tier: int, at: int, blob: bytes) -> bool:
        def call(conn: sqlite3.Connection) -> bool:
            cursor = conn.execute(
                "INSERT INTO series_rows (tier, at, blob) VALUES (?, ?, ?) "
                "ON CONFLICT (tier, at) DO NOTHING",
                (tier, at, blob),
            )

            return cursor.rowcount == 1

        return await self._run(call)

    # ....................... #

    async def replace(self, tier: int, at: int, blob: bytes) -> bool:
        def call(conn: sqlite3.Connection) -> bool:
            cursor = conn.execute(
                "UPDATE series_rows SET blob = ? WHERE tier = ? AND at = ?", (blob, tier, at)
            )

            return cursor.rowcount == 1

        return await self._run(call)

    # ....................... #

    async def rows(
        self,
        tier: int,
        start: int,
        end: int,
        *,
        limit: int | None = None,
    ) -> list[tuple[int, bytes]]:
        def call(conn: sqlite3.Connection) -> list[tuple[int, bytes]]:
            found = conn.execute(
                "SELECT at, blob FROM series_rows WHERE tier = ? AND at >= ? AND at < ? "
                "ORDER BY at LIMIT ?",
                (tier, start, end, -1 if limit is None else limit),
            ).fetchall()

            return [(int(at), bytes(blob)) for at, blob in found]

        return await self._run(call)

    # ....................... #

    async def bounds(self, tier: int) -> tuple[int, int] | None:
        def call(conn: sqlite3.Connection) -> tuple[int, int] | None:
            # Two scalar subqueries: each is one probe of the (tier, at) key, where a combined
            # min/max would scan the whole tier.
            low, high = conn.execute(
                "SELECT (SELECT min(at) FROM series_rows WHERE tier = ?), "
                "(SELECT max(at) FROM series_rows WHERE tier = ?)",
                (tier, tier),
            ).fetchone()

            return None if low is None else (int(low), int(high))

        return await self._run(call)

    # ....................... #

    async def delete_before(self, tier: int, at: int) -> int:
        def call(conn: sqlite3.Connection) -> int:
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    "DELETE FROM series_rows WHERE tier = ? AND at < ?", (tier, at)
                )
                conn.execute("DELETE FROM series_quarantine WHERE tier = ? AND at < ?", (tier, at))

            return cursor.rowcount

        return await self._run(call)

    # ....................... #

    async def quarantined(self, tier: int, start: int, end: int) -> list[int]:
        def call(conn: sqlite3.Connection) -> list[int]:
            found = conn.execute(
                "SELECT at FROM series_quarantine WHERE tier = ? AND at >= ? AND at < ? ORDER BY at",
                (tier, start, end),
            ).fetchall()

            return [int(at) for (at,) in found]

        return await self._run(call)

    # ....................... #

    async def quarantine(self, tier: int, at: int, code: str) -> bool:
        def call(conn: sqlite3.Connection) -> bool:
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT blob FROM series_rows WHERE tier = ? AND at = ?", (tier, at)
                ).fetchone()

                if row is None:
                    return False

                conn.execute(
                    "INSERT OR REPLACE INTO series_quarantine VALUES (?, ?, ?, ?, ?)",
                    (tier, at, row[0], code, int(utcnow().timestamp())),
                )
                conn.execute("DELETE FROM series_rows WHERE tier = ? AND at = ?", (tier, at))

            return True

        return await self._run(call)
