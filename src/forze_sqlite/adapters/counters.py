"""A store's counters in ``<store>.counters.db``, each call one transaction of its own.

Counters run on their own file and connection, so an allocation never joins the caller's
transaction on the documents file and is never undone by its rollback. A counter's suffix
and value are sealed; its expiry stays in clear, so lapsed rows are deleted without being
opened.
"""

import sqlite3
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Final, final

import attrs
from cryptography.exceptions import InvalidTag

from forze.application.contracts.counter import (
    CounterAdminPort,
    CounterCapabilities,
    CounterEntry,
    CounterPort,
    validate_counter_integer,
    validate_counter_ttl,
    validate_counter_value,
)
from forze.application.contracts.crypto import BytesCipherPort, LockableKeyManagementPort
from forze.application.integrations.series import unopenable
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow

from ..kernel.payload import decode_payload, encode_payload
from ..kernel.sealed import (
    ROW_UNREADABLE_CODE,
    ResealReport,
    ResealUnreadable,
    SealedFile,
    token_ref,
)

# ----------------------- #

SWEEP_BATCH: Final = 100
"""Lapsed counters of the spec each write deletes, and of any spec each purge batch deletes."""

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MS: Final = timedelta(milliseconds=1)

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class SqliteCountersFile(SealedFile):
    """``<store>.counters.db``: the counters of every spec routed to the store."""

    schema: ClassVar[tuple[str, ...]] = (
        """CREATE TABLE counters (
            spec       TEXT    NOT NULL,
            ref        BLOB    NOT NULL,
            expires_at INTEGER,
            blob       BLOB    NOT NULL,
            PRIMARY KEY (spec, ref)
        ) WITHOUT ROWID""",
        "CREATE INDEX counters_expiry ON counters (expires_at) WHERE expires_at IS NOT NULL",
    )

    # ....................... #

    async def reseal(
        self,
        cipher: BytesCipherPort,
        lockable: LockableKeyManagementPort | None = None,
    ) -> ResealReport:
        """Re-seal this file's token key and every counter row under the keyring's current key.

        The token key and every row are opened and written again in one transaction; each
        row keeps its ref, expiry, AAD and original plaintext bytes. A row that does not
        open is reported and left untouched. A missing file is left missing.

        :raises CoreException: the keyring's ``core.crypto.locked`` while keys are locked; a
            key-id or infrastructure failure; ``unavailable``
            (``sqlite_store_unopenable``) for a file that does not open.
        """
        if not self.path.exists():
            return ResealReport(resealed=0, unreadable=())

        key = await self.ready(cipher, lockable)
        unreadable: list[ResealUnreadable] = []
        resealed = 0

        async with self.transaction():
            await self.reseal_token_key(cipher, key)
            rows = await self.fetch(
                lambda conn: conn.execute(
                    "SELECT spec, ref, blob FROM counters ORDER BY spec, ref"
                ).fetchall()
            )

            for spec, ref, blob in rows:
                if (
                    not isinstance(spec, str)
                    or not isinstance(ref, bytes)
                    or not isinstance(blob, bytes)
                ):
                    unreadable.append(self._reseal_unreadable(spec, ref, ROW_UNREADABLE_CODE))
                    continue

                aad = self.aad("counter", spec, ref.hex())

                try:
                    payload = await cipher.decrypt(blob, aad=aad, tenant=None)

                except CoreException as error:
                    if not unopenable(error):
                        raise

                    unreadable.append(self._reseal_unreadable(spec, ref, error.code))
                    continue

                try:
                    _check_counter_payload(payload)

                except ValueError:
                    unreadable.append(self._reseal_unreadable(spec, ref, ROW_UNREADABLE_CODE))
                    continue

                new_blob = await cipher.encrypt(payload, tenant=None, aad=aad)

                def update(
                    conn: sqlite3.Connection,
                    *,
                    spec: str = spec,
                    ref: bytes = ref,
                    new_blob: bytes = new_blob,
                ) -> None:
                    conn.execute(
                        "UPDATE counters SET blob = ? WHERE spec = ? AND ref = ?",
                        (new_blob, spec, ref),
                    )

                await self.run(update)
                resealed += 1

        return ResealReport(resealed=resealed, unreadable=tuple(unreadable))


# ....................... #


def _ms(at: datetime) -> int:
    return (at - _EPOCH) // _MS


def _deadline_ms(at: datetime) -> int:
    # Rounded up: a deadline floored to its millisecond could fall at the millisecond the
    # write runs in, where reads and the sweep already count the counter as lapsed.
    return -((_EPOCH - at) // _MS)


# ....................... #


def _check_counter_payload(payload: bytes) -> None:
    """Validate a decrypted counter payload's suffix and value shape."""

    try:
        decoded = decode_payload(payload)
        suffix, value = decoded["suffix"], decoded["value"]

    except (ValueError, KeyError) as error:
        raise ValueError("its payload is malformed") from error

    if type(value) is not int or not (suffix is None or isinstance(suffix, str)):
        raise ValueError("its payload is malformed")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SqliteCounter(CounterPort, CounterAdminPort):
    """A spec's counters: allocation, expiry and enumeration.

    Lifetimes run on the application's clock (:func:`~forze.base.primitives.utcnow`). A
    lapsed counter reads as absent and is overwritten by the next increment; each write also
    deletes up to :data:`SWEEP_BATCH` lapsed counters of the spec, and :meth:`purge_expired`
    deletes those of every spec.
    """

    file: SqliteCountersFile
    spec_name: str
    cipher: BytesCipherPort = attrs.field(repr=False)
    lockable: LockableKeyManagementPort | None = attrs.field(default=None, repr=False)

    # ....................... #

    def capabilities(self) -> CounterCapabilities:
        return CounterCapabilities(expiry=True)

    # ....................... #

    def _unreadable(self, reason: str) -> CoreException:
        return exc.internal(
            f"A stored {self.spec_name!r} counter does not open ({reason}).",
            code=ROW_UNREADABLE_CODE,
            details={"spec": self.spec_name, "reason": reason},
        )

    # ....................... #

    async def _open(self, ref: object, blob: object) -> tuple[str | None, int]:
        if not isinstance(ref, bytes) or not isinstance(blob, bytes):
            raise self._unreadable("a cell is not a blob")

        try:
            payload = decode_payload(
                await self.cipher.decrypt(
                    blob, aad=self.file.aad("counter", self.spec_name, ref.hex()), tenant=None
                )
            )
            suffix, value = payload["suffix"], payload["value"]

        except CoreException as error:
            if unopenable(error):
                raise self._unreadable(error.code) from None

            raise

        except (ValueError, KeyError, InvalidTag):
            raise self._unreadable("its payload is malformed") from None

        # A JSON true is an int to isinstance; no write stores one.
        if type(value) is not int or not (suffix is None or isinstance(suffix, str)):
            raise self._unreadable("its payload is malformed")

        return suffix, value

    # ....................... #

    async def _ref(self, suffix: str | None) -> bytes:
        key = await self.file.ready(self.cipher, self.lockable)

        return token_ref(key, self.spec_name, suffix)

    # ....................... #

    def _select(self, ref: bytes) -> Callable[[sqlite3.Connection], Any]:
        spec = self.spec_name

        return lambda conn: conn.execute(
            "SELECT expires_at, blob FROM counters WHERE spec = ? AND ref = ?", (spec, ref)
        ).fetchone()

    # ....................... #

    async def _live_value(self, ref: bytes, row: Any, now: datetime) -> int | None:
        if row is None:
            return None

        expires_at, blob = row

        if expires_at is not None and expires_at <= _ms(now):
            return None

        return (await self._open(ref, blob))[1]

    # ....................... #

    async def _write(
        self,
        suffix: str | None,
        compute: Callable[[int | None], tuple[int, datetime | None, bool]],
        *,
        operation: str,
    ) -> int:
        """Set the counter to what *compute* makes of its live value, in one transaction.

        *compute* returns the new value, the new expiry and whether to keep the stored one.
        """

        ref = await self._ref(suffix)
        spec = self.spec_name

        async with self.file.transaction():
            now = utcnow()
            row = await self.file.run(self._select(ref))
            current = await self._live_value(ref, row, now)
            value, expires, keep = compute(current)
            validate_counter_value(value, operation=operation)
            expires_ms = row[0] if keep else (None if expires is None else _deadline_ms(expires))
            blob = await self.cipher.encrypt(
                encode_payload({"suffix": suffix, "value": value}),
                tenant=None,
                aad=self.file.aad("counter", spec, ref.hex()),
            )

            def store(conn: sqlite3.Connection) -> None:
                conn.execute(
                    "INSERT OR REPLACE INTO counters (spec, ref, expires_at, blob) "
                    "VALUES (?, ?, ?, ?)",
                    (spec, ref, expires_ms, blob),
                )
                conn.execute(
                    "DELETE FROM counters WHERE (spec, ref) IN (SELECT spec, ref FROM counters "
                    "WHERE spec = ? AND expires_at <= ? LIMIT ?)",
                    (spec, _ms(now), SWEEP_BATCH),
                )

            await self.file.run(store)

        return value

    # ....................... #

    async def _bump(self, by: int, suffix: str | None, ttl: timedelta | None, op: str) -> int:
        validate_counter_ttl(ttl)
        # The step too, not only the sum: -1 plus a step past the largest value lands inside.
        validate_counter_value(by, operation=op)

        if by == 0:
            ref = await self._ref(suffix)
            row = await self.file.fetch(self._select(ref))

            return await self._live_value(ref, row, utcnow()) or 0

        def compute(current: int | None) -> tuple[int, datetime | None, bool]:
            # Creating the counter, a lapsed one too, starts its lifetime; a live one keeps it.
            if current is None:
                return by, None if ttl is None else utcnow() + ttl, False

            return current + by, None, True

        return await self._write(suffix, compute, operation=op)

    # ....................... #

    async def incr(
        self, by: int = 1, *, suffix: str | None = None, ttl: timedelta | None = None
    ) -> int:
        return await self._bump(by, suffix, ttl, "incr")

    # ....................... #

    async def incr_batch(
        self, size: int = 2, *, suffix: str | None = None, ttl: timedelta | None = None
    ) -> list[int]:
        validate_counter_integer(size, operation="incr_batch")

        if size < 1:
            raise exc.precondition("Batch size must be at least 1")

        last = await self._bump(size, suffix, ttl, "incr_batch")

        return list(range(last - size + 1, last + 1))

    # ....................... #

    async def decr(
        self, by: int = 1, *, suffix: str | None = None, ttl: timedelta | None = None
    ) -> int:
        # Before negating it: -True is the int -1.
        validate_counter_integer(by, operation="decr")

        return await self._bump(-by, suffix, ttl, "decr")

    # ....................... #

    async def reset(
        self, value: int = 1, *, suffix: str | None = None, ttl: timedelta | None = None
    ) -> int:
        validate_counter_value(value, operation="reset")
        validate_counter_ttl(ttl)

        # A reset replaces value and lifetime: with no ttl the counter never expires.
        def compute(_current: int | None) -> tuple[int, datetime | None, bool]:
            return value, None if ttl is None else utcnow() + ttl, False

        return await self._write(suffix, compute, operation="reset")

    # ....................... #

    async def list_counters(self) -> Sequence[CounterEntry]:
        await self.file.ready(self.cipher, self.lockable)
        spec = self.spec_name

        # The clock is read once the file is held: a counter lapsing while the read waits for
        # another call is not listed.
        def select(conn: sqlite3.Connection) -> list[Any]:
            return conn.execute(
                "SELECT ref, blob FROM counters WHERE spec = ? "
                "AND (expires_at IS NULL OR expires_at > ?)",
                (spec, _ms(utcnow())),
            ).fetchall()

        rows = await self.file.fetch(select)
        out: list[CounterEntry] = []

        for ref, blob in rows:
            suffix, value = await self._open(ref, blob)
            out.append(CounterEntry(suffix=suffix, value=value))

        return out

    # ....................... #

    async def purge_expired(self) -> int:
        """Delete the lapsed counters of every spec in the file and return how many.

        A lapsed counter already reads as absent, so this reclaims space and changes no answer.
        A write sweeps its own spec only, so a spec no longer written keeps its lapsed counters
        until this runs: call it on a schedule. Rows are found by their expiry, which is in
        clear, so none is opened; they go :data:`SWEEP_BATCH` at a time, each batch in a
        transaction of its own, so other calls on the file run between batches.
        """

        await self.file.ready(self.cipher, self.lockable)
        cutoff = _ms(utcnow())
        purged = 0

        while True:
            async with self.file.transaction():
                deleted: int = await self.file.run(
                    lambda conn: (
                        conn.execute(
                            "DELETE FROM counters WHERE (spec, ref) IN (SELECT spec, ref FROM "
                            "counters WHERE expires_at <= ? LIMIT ?)",
                            (cutoff, SWEEP_BATCH),
                        ).rowcount
                    )
                )

            purged += deleted

            if deleted < SWEEP_BATCH:
                return purged
