"""The transaction manager of a store's documents file."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Final, final

import attrs

from forze.application.contracts.crypto import BytesCipherPort, LockableKeyManagementPort
from forze.application.contracts.transaction import (
    IsolationLevel,
    TransactionManagerPort,
    TransactionScopeKey,
    TxCapabilities,
)

from .documents import SqliteDocumentsFile

# ----------------------- #

SqliteTxScopeKey: Final = TransactionScopeKey("sqlite")

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SqliteTxManager(TransactionManagerPort):
    """Transactions on the documents file, one at a time; a nested scope is a savepoint.

    Every isolation level is reported, since no two transactions on the file overlap. A
    read-only root runs under ``PRAGMA query_only``, so SQLite refuses a write in it. There is
    no transaction-scoped lock: every transaction already excludes every other.
    """

    file: SqliteDocumentsFile
    cipher: BytesCipherPort = attrs.field(repr=False)
    lockable: LockableKeyManagementPort | None = attrs.field(default=None, repr=False)

    # ....................... #

    @property
    def scope_key(self) -> TransactionScopeKey:
        return SqliteTxScopeKey

    # ....................... #

    def capabilities(self) -> TxCapabilities:
        return TxCapabilities(isolation=frozenset(IsolationLevel), savepoints=True)

    # ....................... #

    def read_only_enforced(self) -> bool:
        """Whether the root open on this task began read-only, so the file refuses its writes.

        ``query_only`` refuses every write to the file, whichever port sends it. ``False`` for a
        scope inside a root that may write. Counters live in another file and were never part
        of the transaction.
        """

        return self.file.in_read_only_root()

    # ....................... #

    def is_transactionally_enlisted(self) -> bool:
        """Whether a scope opened now joins this task's open transaction on the file."""

        return self.file.in_transaction()

    # ....................... #

    @asynccontextmanager
    async def transaction(
        self,
        *,
        read_only: bool = False,
        isolation: IsolationLevel | None = None,
    ) -> AsyncIterator[None]:
        # Serial transactions meet every level, so *isolation* asks for nothing more.
        _ = isolation
        # The probe first: with the keys locked the scope refuses before it begins.
        await self.file.ready(self.cipher, self.lockable)

        async with self.file.transaction(read_only=read_only):
            yield
