"""Structural protocol for Postgres clients (single DSN or tenant-routed)."""

from forze_postgres._compat import require_psycopg

require_psycopg()

# ....................... #

import asyncio
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import (
    Any,
    Literal,
    Protocol,
    overload,
)

from psycopg import AsyncConnection
from psycopg.abc import Params, QueryNoTemplate

from forze.base.primitives import JsonDict

from .types import RowFactory
from .value_objects import DeadlinePushdownPolicy, PostgresTransactionOptions

# ----------------------- #


class PostgresClientPort(Protocol):
    """Operations implemented by :class:`PostgresClient` and routed variants.

    **Commits and transactions:** :meth:`execute` and :meth:`execute_many` commit
    automatically when *not* inside a transaction (no context-bound connection).
    :meth:`fetch_one`, :meth:`fetch_all`, and :meth:`fetch_value` default to
    ``commit=False``; pass ``commit=True`` on a fetch only when you intentionally
    want an auto-commit read outside an explicit :meth:`transaction` block.
    """

    def close(self) -> Awaitable[None]:
        """Close pools / release resources."""

        ...  # pragma: no cover

    def health(self) -> Awaitable[tuple[str, bool]]:
        """Connectivity probe."""

        ...  # pragma: no cover

    def is_in_transaction(self) -> bool: ...  # pragma: no cover

    def query_concurrency_limit(self) -> int: ...  # pragma: no cover

    def deadline_pushdown(self) -> DeadlinePushdownPolicy | None:
        """The invocation-deadline ``statement_timeout`` push-down policy, or ``None`` when
        disabled (see ``PostgresConfig.push_invocation_deadline``)."""

        ...  # pragma: no cover

    async def apply_statement_timeout(self, ms: int) -> None:
        """Set ``statement_timeout`` on the current root transaction, deferring to
        materialization for a not-yet-opened lazy scope (so it forces no early checkout)."""

        ...  # pragma: no cover

    def gather_concurrency_semaphore(self) -> asyncio.Semaphore:
        """Shared semaphore for :func:`~forze_postgres.kernel.client.gather_db_work`."""

        ...  # pragma: no cover

    def require_transaction(self) -> None: ...  # pragma: no cover

    def bound_connection(
        self,
    ) -> AbstractAsyncContextManager[AsyncConnection]: ...  # pragma: no cover

    def transaction(
        self,
        *,
        options: PostgresTransactionOptions | None = None,
    ) -> AbstractAsyncContextManager[AsyncConnection | None]: ...  # pragma: no cover

    def detached(self) -> AbstractAsyncContextManager[None]: ...  # pragma: no cover

    def local_settings(self, values: Mapping[str, str]) -> AbstractAsyncContextManager[None]:
        """Run the body with *values* set transaction-locally before each of its statements,
        opening a root transaction when none is open."""

        ...  # pragma: no cover

    async def carry_local_settings(self, values: Mapping[str, str]) -> None:
        """Set *values* transaction-locally on the current transaction, once."""

        ...  # pragma: no cover

    def advisory_xact_lock(self, key: int, *, shared: bool = False) -> Awaitable[None]:
        """Take Postgres's transaction-scoped advisory lock on *key* until the transaction ends.

        Exclusive by default; *shared* holders exclude only exclusive ones. Waits for a
        conflicting holder, transaction- or session-scoped alike.

        :raises CoreException: ``precondition`` (``tx_lock_outside_transaction``) outside a
            transaction, and ``precondition`` (``advisory_key_out_of_range``) for a key that
            is not a signed 64-bit ``int``.
        """

        ...  # pragma: no cover

    def advisory_session_lock(
        self,
        key: int,
        *,
        shared: bool = False,
    ) -> AbstractAsyncContextManager[None]:
        """Hold Postgres's session-scoped advisory lock on *key* for the scope's duration.

        The lock lives on a pool connection of its own, kept out of the pool until the scope
        ends, so statements inside the scope run as they would without it. A process that dies
        closes that connection, and Postgres frees the lock with it.

        :raises CoreException: ``precondition`` (``advisory_key_out_of_range``) for a key that
            is not a signed 64-bit ``int``.
        """

        ...  # pragma: no cover

    @property
    def acquire_timeout(self) -> timedelta:
        """Pool-connection acquire timeout — the client-side wait a statement can
        spend queued before its server-side clocks start. Exposed so consumers
        declaring latency bounds (e.g. rotation targets) can validate against the
        configured truth instead of an independent estimate."""
        ...  # pragma: no cover

    @overload
    def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: Literal[False] = False,
    ) -> Awaitable[None]: ...

    @overload
    def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: Literal[True],
    ) -> Awaitable[int]: ...

    def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: bool = False,
    ) -> Awaitable[int | None]: ...  # pragma: no cover

    def execute_many(
        self,
        query: QueryNoTemplate,
        params: Sequence[Params],
    ) -> Awaitable[None]: ...  # pragma: no cover

    def copy_rows(
        self,
        target: tuple[str, str],
        columns: Sequence[str],
        rows: Iterable[Sequence[Any]] | AsyncIterable[Sequence[Any]],
        *,
        binary: bool = False,
        column_types: Sequence[str] | None = None,
    ) -> Awaitable[int]:
        """Bulk-load *rows* into ``(schema, table)`` via ``COPY … FROM STDIN``.

        The engine's designed bulk path, and the reason it belongs on the port rather than
        in each caller: ``target`` and ``columns`` are composed through
        :mod:`psycopg.sql`, so the runtime identifiers that a hand-rolled ``COPY`` has to
        f-format — at the exact spot where a mistake writes garbage at scale — are never
        formatted into SQL by application code.

        :returns: the server-reported row count.
        """

        ...  # pragma: no cover

    @overload
    def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["dict"] = "dict",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> Awaitable[list[JsonDict]]: ...

    @overload
    def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["tuple"],
        commit: bool = False,
        prepare: bool | None = None,
    ) -> Awaitable[list[tuple[Any, ...]]]: ...

    def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: RowFactory = "dict",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> Awaitable[list[JsonDict] | list[tuple[Any, ...]]]: ...  # pragma: no cover

    def fetch_all_scoped(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        statement_timeout: timedelta | None = None,
        search_path: str | None = None,
    ) -> Awaitable[list[JsonDict]]:
        """Return all rows of *query*, run under a transaction-local ``statement_timeout``
        (which only lowers the one in force) and ``search_path`` (*search_path*, then
        ``public``). The settings never outlive the query."""

        ...  # pragma: no cover

    def fetch_all_batched(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        batch_size: int = 2000,
        row_factory: RowFactory = "dict",
        commit: bool = False,
        local_settings: Mapping[str, str] | None = None,
        before: Callable[[], Awaitable[object]] | None = None,
    ) -> AsyncGenerator[list[JsonDict] | list[tuple[Any, ...]]]: ...  # pragma: no cover

    @overload
    def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["dict"] = "dict",
        commit: bool = False,
    ) -> Awaitable[JsonDict | None]: ...

    @overload
    def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["tuple"],
        commit: bool = False,
    ) -> Awaitable[tuple[Any, ...] | None]: ...

    def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: RowFactory = "dict",
        commit: bool = False,
    ) -> Awaitable[JsonDict | tuple[Any, ...] | None]: ...  # pragma: no cover

    def fetch_value(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        default: Any = None,
    ) -> Awaitable[Any]: ...  # pragma: no cover
