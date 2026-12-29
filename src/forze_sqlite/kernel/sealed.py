"""A sealed store file: its format version, its token key, the probe, one transaction at a time.

Shared by the documents file and the counters file. Each file holds a 32-byte token key, made
when the file is created and sealed by the keyring under its own associated data; opening it is
the store's probe, run before the first call and again after each lock of the keys. While the
keys are locked, every call refuses with the keyring's own error, empty store or not.
"""

import asyncio
import hashlib
import hmac
import sqlite3
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Final, final
from uuid import UUID

import attrs
from cryptography.hazmat.primitives.ciphers.aead import AESSIV

from forze.application.contracts.crypto import BytesCipherPort, LockableKeyManagementPort
from forze.application.integrations.series import unopenable
from forze.base.exceptions import CoreException, exc
from forze.base.logging import Logger
from forze.base.primitives import secure_random_bytes

from .files import STORE_BUSY_CODE, close_private_database, open_private_database

if TYPE_CHECKING:
    from .client import SqliteClient

# ----------------------- #

FORMAT: Final = 1
"""The file format this build writes and reads, kept in ``PRAGMA user_version``."""

STORE_UNOPENABLE_CODE: Final = "sqlite_store_unopenable"
"""A store whose token key does not open under the current keys, or whose file is damaged."""

STORE_NEWER_CODE: Final = "sqlite_store_newer"
"""A store written by a newer forze, in a format this build cannot read."""

ROW_UNREADABLE_CODE: Final = "sqlite_row_unreadable"
"""A row that does not open or decode."""

_KEY_ID_UNAUTHORIZED_CODE: Final = "core.crypto.key_id_unauthorized"
"""The keyring refused an envelope key id the directory does not name."""

TRANSACTION_ENDED_CODE: Final = "sqlite_transaction_ended"
"""A statement or nested scope of a transaction that has ended."""

TRANSACTION_CONCURRENT_WRITE_CODE: Final = "sqlite_transaction_concurrent_write"
"""A second task writing inside a transaction while another task's write is open in it."""

TOKEN_KEY_SIZE: Final = 32

_STORE_TABLE: Final = """CREATE TABLE forze_store (
    key   TEXT PRIMARY KEY,
    value BLOB NOT NULL
) WITHOUT ROWID"""


_NONE: Final = b"\xff\xff\xff\xff"

_DAMAGE: Final = frozenset({sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB})
_CONTENTION: Final = frozenset({sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})

_logger = Logger("sqlite.reseal")

# ....................... #


def _primary(error: sqlite3.Error) -> int:
    return getattr(error, "sqlite_errorcode", 0) & 0xFF


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ResealUnreadable:
    """One stored row a re-seal could not open, left untouched in its place."""

    file: str
    """The file's stem."""

    spec: str
    """The spec the row belongs to."""

    ref_hex: str
    """The row's ref as hex (never a decrypted document id)."""

    code: str
    """Why the row did not open."""


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ResealReport:
    """What one re-seal did to a file, or to a store's live files."""

    resealed: int
    """Stored rows re-sealed under the current key (the token key is not counted)."""

    unreadable: tuple[ResealUnreadable, ...]
    """Rows that did not open, reported and left in place."""


# ....................... #


def _spec_text(spec: object) -> str:
    return spec if isinstance(spec, str) else repr(spec)


def _ref_text(ref: object) -> str:
    return ref.hex() if isinstance(ref, bytes) else repr(ref)


# ....................... #


def token_ref(key: bytes, *parts: str | None) -> bytes:
    """A keyed token of *parts*: HMAC-SHA256 over each part's length and bytes, ``None``
    encoded apart from ``""``. One-way: what it names cannot be read back from it."""

    mac = hmac.new(key, digestmod=hashlib.sha256)

    for part in parts:
        if part is None:
            mac.update(_NONE)

        else:
            data = part.encode()
            mac.update(len(data).to_bytes(4, "big") + data)

    return mac.digest()


# ....................... #


def id_ref(key: bytes, spec: str, record_id: UUID) -> bytes:
    """A keyed token of a document's id: deterministic, so a read by id computes it, and
    reversible with *key* (:func:`ref_id`), so a scan learns the id each row opens under. 32
    bytes; the id's creation time is not readable from it."""

    return AESSIV(key).encrypt(record_id.bytes, [spec.encode()])


# ....................... #


def ref_id(key: bytes, spec: str, ref: bytes) -> UUID:
    """The id :func:`id_ref` made *ref* of.

    :raises cryptography.exceptions.InvalidTag: *ref* was not made under *key* for *spec*.
    """

    return UUID(bytes=AESSIV(key).decrypt(ref, [spec.encode()]))


# ....................... #


@attrs.define(slots=True, eq=False)
class _Tx:
    """The transaction open on a file, owned by the task that opened it."""

    read_only: bool
    savepoints: int = 0

    begun: bool = False
    """Set on the worker thread once BEGIN has run."""

    ended: bool = False
    """Set on the worker thread by the call that commits or rolls it back, so a statement
    queued after that call sees it."""

    open: list[str] = attrs.Factory(list)
    """The savepoints open on the connection, outermost first; kept on the worker thread."""

    writers: list[asyncio.Task[object] | None] = attrs.Factory(list)
    """The task of each open savepoint, innermost last."""


# ....................... #


@attrs.define(slots=True, kw_only=True, eq=False)
class SealedFile:
    """One sealed database file under the client's directory, created ``0600``.

    One connection holds it: the connection takes SQLite's exclusive lock when it opens, and a
    second process, or a second client in this one, is refused (``sqlite_store_busy``). Each
    commit is synced to disk. A file that does not open is refused
    (``sqlite_store_unopenable``) and left as it is.

    Transactions run one at a time on one asyncio lock. The open one is carried in a context
    variable and checked against the file's current one, so a call inside it runs at once, and
    a call a task starts after it ended waits like any other. A statement still running for a
    transaction that has ended is refused (``sqlite_transaction_ended``), and so is a second
    task writing inside a transaction while another task's write is open in it
    (``sqlite_transaction_concurrent_write``). When SQLite rolls a transaction back on its own
    (a full disk), the error that lost it is raised, and every later statement and the commit
    are refused (``sqlite_transaction_ended``).
    """

    schema: ClassVar[tuple[str, ...]] = ()
    """The file's own tables, created with the token key in a new file."""

    client: "SqliteClient"
    path: Path

    _conn: sqlite3.Connection | None = attrs.field(default=None, init=False, repr=False)
    _key: bytes | None = attrs.field(default=None, init=False, repr=False)
    _hooked: bool = attrs.field(default=False, init=False, repr=False)
    _epoch: int = attrs.field(default=0, init=False, repr=False)
    _probe_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False, repr=False)
    _lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False, repr=False)
    _current: _Tx | None = attrs.field(default=None, init=False, repr=False)
    _open_tx: ContextVar[_Tx | None] = attrs.field(
        factory=lambda: ContextVar("forze_sqlite_tx", default=None), init=False, repr=False
    )

    # ....................... #

    @property
    def stem(self) -> str:
        """The file's name without ``.db``: the ``{file}`` of its associated data."""

        return self.path.stem

    # ....................... #

    def aad(self, *parts: str) -> bytes:
        """Associated data binding a sealed value to this file and *parts*."""

        return "/".join(("forze/sqlite/v1", self.stem, *parts)).encode()

    # ....................... #

    async def open_value(self, cipher: BytesCipherPort, blob: bytes, *, aad: bytes) -> bytes:
        """Decrypt one value sealed by this file under the deployment's key."""

        return await cipher.decrypt(blob, tenant=None, aad=aad)

    # ....................... #

    def _unopenable(self, reason: str) -> CoreException:
        return exc.unavailable(
            f"SQLite store {self.path} does not open ({reason}); it is left as it is. Restore "
            "the key file it was sealed under, or move the file away to start anew.",
            code=STORE_UNOPENABLE_CODE,
            details={"path": str(self.path), "reason": reason},
        )

    # ....................... #

    def _connection(self) -> sqlite3.Connection:
        if self._conn is not None:
            return self._conn

        conn = open_private_database(self.path, timeout=0)

        try:
            conn.execute("PRAGMA locking_mode = EXCLUSIVE")
            conn.execute("PRAGMA synchronous = FULL")
            # An empty write transaction takes the exclusive lock, which the locking mode then
            # keeps until the connection closes: a second process cannot open the file.
            conn.execute("BEGIN EXCLUSIVE")
            conn.execute("COMMIT")
            (check,) = conn.execute("PRAGMA quick_check").fetchone()

            if check != "ok":
                raise self._unopenable(str(check))

        except sqlite3.Error as error:
            close_private_database(conn)

            if _primary(error) in _CONTENTION:
                raise exc.unavailable(
                    f"SQLite store {self.path} is held by another process; one process holds a "
                    "store",
                    code=STORE_BUSY_CODE,
                    details={"path": str(self.path)},
                ) from None

            if _primary(error) in _DAMAGE:
                raise self._unopenable(str(error)) from None

            raise

        except BaseException:
            close_private_database(conn)
            raise

        self._conn = conn

        return conn

    # ....................... #

    def close_sync(self) -> None:
        if self._conn is not None:
            conn, self._conn = self._conn, None
            close_private_database(conn)

    # ....................... #

    async def run[T](self, call: Callable[[sqlite3.Connection], T]) -> T:
        """Run *call* with the file's connection on the client's worker thread, inside this
        task's transaction when it has one, else once no transaction is open, so it never runs
        inside another task's on the shared connection.

        :raises CoreException: ``precondition`` (``sqlite_transaction_ended``) when this task's
            transaction ended before *call* ran; ``precondition``
            (``sqlite_transaction_concurrent_write``) while another task's savepoint is open in
            it; ``precondition`` (``sqlite_read_only``) for a write in a read-only transaction;
            ``infrastructure`` (``sqlite_store_failed``) for any other SQLite or file error.
        """

        tx = self._open_tx.get()

        if tx is not None:
            _refuse_another_writer(tx)
            return await self._run(call, tx)

        async with self._lock:
            return await self._run(call, None)

    # ....................... #

    async def _run[T](self, call: Callable[[sqlite3.Connection], T], tx: _Tx | None) -> T:
        def guarded() -> T:
            # Checked on the worker, where the call ending the transaction set the flag: a
            # statement queued after it would otherwise run outside it, or in another one.
            if tx is not None and tx.ended:
                raise exc.precondition(
                    "The transaction this call ran in has ended; nothing more of the call is written",
                    code=TRANSACTION_ENDED_CODE,
                )

            try:
                return call(self._connection())

            except sqlite3.Error as error:
                _notice_a_lost_transaction(self._conn, tx)

                if _primary(error) == sqlite3.SQLITE_READONLY:
                    raise exc.precondition(
                        "A write in a read-only transaction",
                        code="sqlite_read_only",
                    ) from error

                raise exc.infrastructure(
                    f"SQLite store failed: {error}",
                    code="sqlite_store_failed",
                    details={"path": str(self.path)},
                ) from error

            except OSError as error:
                raise exc.infrastructure(
                    f"SQLite store failed: {error}",
                    code="sqlite_store_failed",
                    details={"path": str(self.path)},
                ) from error

        return await self.client.run(guarded)

    # ....................... #

    async def ready(
        self,
        cipher: BytesCipherPort,
        lockable: LockableKeyManagementPort | None,
    ) -> bytes:
        """The file's token key, opened once per unlock: the probe every call runs first.

        :raises CoreException: the keyring's ``core.crypto.locked`` while the keys are locked;
            ``unavailable`` (``sqlite_store_unopenable``, ``sqlite_store_busy``) for a store
            that does not open or another process holds; ``configuration``
            (``sqlite_store_newer``) for a newer format.
        """

        if self._key is not None:
            return self._key

        async with self._probe_lock:
            if self._key is not None:
                return self._key

            if lockable is not None and not self._hooked:
                lockable.on_lock(self._forget)
                self._hooked = True

            epoch = self._epoch
            key = await self._probe(cipher)

            # Keys locked while the probe ran: what it opened may not hold, so probe again.
            if self._epoch == epoch:
                self._key = key

            return key

    # ....................... #

    async def sealed_key(self) -> bytes | None:
        """The token key as the file stores it, sealed; ``None`` in a file that holds none."""

        return await self.fetch(self._read_format)

    # ....................... #

    def _forget(self) -> None:
        self._key = None
        self._epoch += 1

    # ....................... #

    async def _probe(self, cipher: BytesCipherPort) -> bytes:
        # File-level, not the caller's: a transaction the caller outlived must not refuse it.
        sealed = await self._run(self._read_format, None)
        aad = self.aad("token_key")

        if sealed is None:
            # A new file: the tables, the sealed key and the version land in one transaction.
            key = secure_random_bytes(TOKEN_KEY_SIZE)
            blob = await cipher.encrypt(key, tenant=None, aad=aad)
            await self._run(lambda conn: self._create(conn, blob), None)

            return key

        try:
            key = await cipher.decrypt(sealed, aad=aad, tenant=None)

        except CoreException as error:
            if unopenable(error) or error.code == _KEY_ID_UNAUTHORIZED_CODE:
                raise self._unopenable(f"its token key does not open: {error.code}") from None

            raise

        if len(key) != TOKEN_KEY_SIZE:
            raise self._unopenable("its token key is malformed")

        return key

    # ....................... #

    async def reseal_token_key(self, cipher: BytesCipherPort, key: bytes) -> None:
        """Re-encrypt *key* under *cipher* and replace the token-key envelope in place.

        Runs inside the caller's transaction, so its write rolls back with the rest.
        """

        blob = await cipher.encrypt(key, tenant=None, aad=self.aad("token_key"))
        await self.run(
            lambda conn: conn.execute(
                "UPDATE forze_store SET value = ? WHERE key = 'token_key'", (blob,)
            )
        )

    # ....................... #

    def _reseal_unreadable(self, spec: object, ref: object, code: str) -> ResealUnreadable:
        entry = ResealUnreadable(
            file=self.stem,
            spec=_spec_text(spec),
            ref_hex=_ref_text(ref),
            code=code,
        )
        _logger.warning(
            "SQLite row does not open on re-seal; leaving it in place",
            file=entry.file,
            spec=entry.spec,
            ref=entry.ref_hex,
            code=entry.code,
        )

        return entry

    # ....................... #

    def _read_format(self, conn: sqlite3.Connection) -> bytes | None:
        # Format 1 is the only one, so there is no migration to run yet: a lower version is a
        # new file, and a higher one is refused before anything is read.
        (version,) = conn.execute("PRAGMA user_version").fetchone()

        if version < 0:
            raise self._unopenable(f"its format version {version} is not one forze writes")

        if version > FORMAT:
            raise exc.configuration(
                f"SQLite store {self.path} was written by a newer forze (format {version}; "
                f"this build reads up to {FORMAT}). A store is never downgraded: run the "
                "forze that wrote it.",
                code=STORE_NEWER_CODE,
                details={"path": str(self.path), "format": version, "supported": FORMAT},
            )

        if version == 0:
            (tables,) = conn.execute("SELECT count(*) FROM sqlite_master").fetchone()

            if tables:
                raise self._unopenable("it holds tables but no format version")

            return None

        # Checked first, so a file missing the table reads as damage, not as a failing store.
        columns = {name for _, name, *_ in conn.execute("PRAGMA table_info(forze_store)")}

        if not {"key", "value"} <= columns:
            raise self._unopenable("it holds no token key")

        row = conn.execute("SELECT value FROM forze_store WHERE key = 'token_key'").fetchone()

        if row is None or not isinstance(row[0], bytes):
            raise self._unopenable("it holds no token key")

        return row[0]

    # ....................... #

    def _create(self, conn: sqlite3.Connection, sealed_key: bytes) -> None:
        conn.execute("BEGIN IMMEDIATE")

        try:
            for statement in (_STORE_TABLE, *self.schema):
                conn.execute(statement)

            conn.execute(
                "INSERT INTO forze_store (key, value) VALUES ('token_key', ?)", (sealed_key,)
            )
            conn.execute(f"PRAGMA user_version = {FORMAT}")
            conn.execute("COMMIT")

        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")

            raise

    # ....................... #

    def in_transaction(self) -> bool:
        """Whether this task's open transaction is the file's current one."""

        tx = self._open_tx.get()

        return tx is not None and tx is self._current

    # ....................... #

    def in_read_only_root(self) -> bool:
        """Whether this task's open transaction is the file's current one and its root began
        read-only, under ``query_only``. A savepoint takes its root's answer."""

        tx = self._open_tx.get()

        return tx is not None and tx is self._current and tx.read_only

    # ....................... #

    async def fetch[T](self, call: Callable[[sqlite3.Connection], T]) -> T:
        """Run a read: at once inside this task's transaction, else once no transaction is open,
        so it never sees another task's uncommitted writes on the shared connection."""

        if self.in_transaction():
            # A read is not refused while another task's savepoint is open: it changes nothing
            # that savepoint could undo.
            return await self._run(call, self._open_tx.get())

        async with self._lock:
            return await self._run(call, None)

    # ....................... #

    @asynccontextmanager
    async def transaction(self, *, read_only: bool = False) -> AsyncIterator[None]:
        """A transaction on the file: a root that waits for the file's lock, or a savepoint
        inside this task's open one. A root marked *read_only* runs under ``query_only``."""

        tx = self._open_tx.get()

        if tx is not None and tx is self._current:
            async with self._savepoint(tx):
                yield

            return

        if tx is not None and asyncio.current_task() in tx.writers:
            # Midway through a write of a transaction that has ended: a new root would commit
            # the rest of it on its own.
            raise exc.precondition(
                "The transaction this call ran in has ended; nothing more of the call is written",
                code=TRANSACTION_ENDED_CODE,
            )

        async with self._lock:
            tx = _Tx(read_only=read_only)
            # Owned before BEGIN is sent, so a cancellation landing while it runs on the worker
            # still rolls it back: the worker runs calls in order, after BEGIN.
            self._current = tx
            token = self._open_tx.set(tx)

            try:
                try:
                    await self.run(lambda conn: _begin(conn, tx))
                    yield

                except BaseException:
                    # Shielded: a cancellation must not leave the transaction open.
                    await asyncio.shield(self._run(lambda conn: _end(conn, None, tx), None))
                    raise

                await asyncio.shield(self._run(lambda conn: _end(conn, "COMMIT", tx), None))

            finally:
                self._current = None

                # A scope abandoned and finalized by the garbage collector exits in another
                # context, where the token does not apply; the variable dies with its own.
                with suppress(ValueError):
                    self._open_tx.reset(token)

    # ....................... #

    @asynccontextmanager
    async def _savepoint(self, tx: _Tx) -> AsyncIterator[None]:
        _refuse_another_writer(tx)
        tx.savepoints += 1
        name = f"forze_{tx.savepoints}"
        tx.writers.append(asyncio.current_task())

        try:
            try:
                await self.run(lambda conn: _open_savepoint(conn, tx, name))
                yield

            except BaseException:
                await asyncio.shield(self._run(lambda conn: _undo_savepoint(conn, tx, name), None))
                raise

            # Shielded: a RELEASE cancelled while queued would leave the savepoint open, and the
            # root's later writes inside it. The shield runs it as a task of its own, which owns
            # no savepoint, so it skips the writer check.
            await asyncio.shield(self._run(lambda conn: _release_savepoint(conn, tx, name), tx))

        finally:
            tx.writers.pop()


# ....................... #


def _refuse_another_writer(tx: _Tx) -> None:
    # Savepoints nest within one task. Another task's write, a savepoint or a bare statement,
    # would land inside the open one and be released or undone with it by a task that does
    # not own it. Once the transaction has ended, the call is refused as ended instead.
    if tx.writers and tx.writers[-1] is not asyncio.current_task() and not tx.ended:
        raise exc.precondition(
            "Another task is writing inside this transaction; write from one task at a "
            "time, or give each its own transaction",
            code=TRANSACTION_CONCURRENT_WRITE_CODE,
        )


# ....................... #


def _begin(conn: sqlite3.Connection, tx: _Tx) -> None:
    if tx.read_only:
        conn.execute("PRAGMA query_only = ON")

    try:
        # IMMEDIATE asks for the write lock, which query_only refuses; the connection holds
        # the file's exclusive lock already.
        conn.execute("BEGIN" if tx.read_only else "BEGIN IMMEDIATE")

    except BaseException:
        if tx.read_only:
            conn.execute("PRAGMA query_only = OFF")

        raise

    tx.begun = True


# ....................... #


def _notice_a_lost_transaction(conn: sqlite3.Connection | None, tx: _Tx | None) -> None:
    # Some errors (a full disk among them) make SQLite roll the whole transaction back, not
    # just the statement. What ran next would autocommit, so the transaction ends here, and
    # its savepoints with it: undoing one would fail and hide the error that lost it.
    if tx is None or not tx.begun or tx.ended:
        return

    if conn is None or not conn.in_transaction:
        tx.ended = True
        tx.open.clear()


# ....................... #


def _end(conn: sqlite3.Connection, verb: str | None, tx: _Tx) -> None:
    """Commit (*verb* ``"COMMIT"``) or roll back whatever of *tx* reached the connection, a
    BEGIN cut short included, and mark it ended.

    A savepoint still open at the commit belongs to a call another task has not finished: it
    is undone first, so the commit keeps none of that call.
    """

    try:
        if verb is not None and tx.ended:
            raise exc.precondition(
                "SQLite rolled the transaction back before its commit; nothing of it is written",
                code=TRANSACTION_ENDED_CODE,
            )

        if verb is not None:
            if tx.open:
                conn.execute(f"ROLLBACK TO {tx.open[0]}")
                conn.execute(f"RELEASE {tx.open[0]}")

            conn.execute(verb)

        elif conn.in_transaction:
            conn.execute("ROLLBACK")

    except sqlite3.Error:
        if conn.in_transaction:
            conn.execute("ROLLBACK")

        raise

    finally:
        tx.ended = True
        tx.open.clear()

        if tx.read_only:
            conn.execute("PRAGMA query_only = OFF")


# ....................... #


def _open_savepoint(conn: sqlite3.Connection, tx: _Tx, name: str) -> None:
    conn.execute(f"SAVEPOINT {name}")
    tx.open.append(name)


# ....................... #


def _release_savepoint(conn: sqlite3.Connection, tx: _Tx, name: str) -> None:
    conn.execute(f"RELEASE {name}")
    del tx.open[tx.open.index(name) :]


# ....................... #


def _undo_savepoint(conn: sqlite3.Connection, tx: _Tx, name: str) -> None:
    # Absent when SAVEPOINT never ran (cancelled before the worker reached it), or when the
    # root has ended and its commit or rollback settled it already.
    if name in tx.open:
        conn.execute(f"ROLLBACK TO {name}")
        conn.execute(f"RELEASE {name}")
        del tx.open[tx.open.index(name) :]
