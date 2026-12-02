"""The SQLite client: one connection per database file, all on one worker thread."""

import asyncio
import contextvars
import re
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Final, Protocol, final

import attrs

from forze.base.exceptions import exc

# ----------------------- #

_SAFE_NAME: Final = re.compile(r"[A-Za-z0-9_.-]{1,128}")

# ....................... #


def safe_file_stem(name: str) -> str:
    """*name* as a file name under the client's directory, or a ``configuration`` error.

    A spec name is not validated as a path component, so one with a ``/``, a leading ``.``
    or another character outside ``[A-Za-z0-9_.-]`` could reach outside the directory or
    name another store's file.
    """

    if not _SAFE_NAME.fullmatch(name) or name.startswith("."):
        raise exc.configuration(
            f"SQLite store name {name!r} is not a safe file name: use 1-128 characters from "
            "[A-Za-z0-9_.-], not starting with '.'",
            code="sqlite_store_name_unsafe",
        )

    return name


# ....................... #


class SqliteStore(Protocol):
    """A store the client keeps: one database file, closed with the client."""

    def close_sync(self) -> None:
        """Close the file's connection; called on the worker thread."""

        ...  # pragma: no cover


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class SqliteClient:
    """Database files under :attr:`directory`, opened on first use.

    ``sqlite3`` connections may only be used on the thread that opened them, and forze keeps
    one connection per database: every statement runs on this client's single worker thread,
    off the event loop.
    """

    directory: Path = attrs.field(converter=Path)
    """Where the database files live; created ``0700`` on first use when missing."""

    _executor: ThreadPoolExecutor = attrs.field(
        factory=lambda: ThreadPoolExecutor(max_workers=1, thread_name_prefix="forze-sqlite"),
        init=False,
        repr=False,
    )
    _stores: dict[str, SqliteStore] = attrs.field(factory=dict, init=False, repr=False)
    _closed: bool = attrs.field(default=False, init=False)
    _closing: "asyncio.Future[None] | None" = attrs.field(default=None, init=False, repr=False)

    # ....................... #

    async def run[T](self, call: Callable[[], T]) -> T:
        """Run *call* on the worker thread, in a copy of the caller's context, so a bound time
        source or log field reaches it."""

        if self._closed:
            raise exc.unavailable("The SQLite client is closed", code="sqlite_client_closed")

        context = contextvars.copy_context()

        return await asyncio.get_running_loop().run_in_executor(self._executor, context.run, call)

    # ....................... #

    def store[S: SqliteStore](self, name: str, kind: type[S], build: Callable[[Path], S]) -> S:
        """The store named *name*, a *kind*, built from its file's path on first use and kept
        for the client's lifetime, so its state outlives any one resolve.

        :raises CoreException: ``configuration`` for a name that is not a safe file name, or
            one already kept as another kind; ``unavailable`` once the client is closing.
        """

        stem = safe_file_stem(name)

        if (store := self._stores.get(stem)) is None:
            # A store built now would miss the teardown's snapshot and never be closed.
            if self._closed:
                raise exc.unavailable("The SQLite client is closed", code="sqlite_client_closed")

            # Names differing only in case are one file on a case-insensitive filesystem.
            if any(other.casefold() == stem.casefold() for other in self._stores):
                raise exc.configuration(
                    f"SQLite store name {name!r} differs from another only in case; both would "
                    "be one file on a case-insensitive filesystem",
                    code="sqlite_store_name_case_clash",
                )

            store = self._stores[stem] = build(self.directory / f"{stem}.db")

        if not isinstance(store, kind):
            raise exc.configuration(
                f"SQLite store {name!r} is a {type(store).__name__}, not a {kind.__name__}",
                code="sqlite_store_kind_clash",
            )

        return store

    # ....................... #

    async def close(self) -> None:
        """Close every connection, then the worker thread."""

        if self._closing is None:
            # Closed before the first await: a call arriving meanwhile is refused, rather than
            # queued behind the close to reopen a file nothing would close again.
            self._closed = True
            self._closing = asyncio.ensure_future(self._teardown())

        # Shielded, so a cancelled caller does not cancel the teardown; another close awaits it.
        await asyncio.shield(self._closing)

    # ....................... #

    async def _teardown(self) -> None:
        stores = list(self._stores.values())

        def close_all() -> None:
            # Every store gets its close, whichever fails; then every failure is raised.
            failures: list[Exception] = []

            for store in stores:
                try:
                    store.close_sync()

                except Exception as error:
                    failures.append(error)

            if len(failures) == 1:
                raise failures[0]

            if failures:
                raise ExceptionGroup("SQLite client close failed", failures) from failures[0]

        try:
            await asyncio.get_running_loop().run_in_executor(self._executor, close_all)

        finally:
            # Joined off the loop: if close_all is still running, the join waits for it.
            await asyncio.to_thread(self._executor.shutdown, wait=True)
