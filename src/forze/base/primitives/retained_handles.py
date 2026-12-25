"""Per-owner retained-handle ledger shared by integration kernel clients.

A handle owns one driver resource or cleanup obligation for a lifecycle
generation. Registration happens before the first failible await after the
resource exists; removal happens only after the release continuation confirms
the resource gone, or at an explicit ownership transfer.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import final

import attrs

from .._logger import logger

# ----------------------- #


@attrs.define(slots=True, eq=False)
class RetainedHandle:
    """One retained resource or cleanup obligation owned by a ledger."""

    kind: str
    resource: object
    release: Callable[[], Awaitable[bool]]
    token: object | None = None
    description: str = ""
    task: asyncio.Task[bool] | None = None
    confirmed: bool = False
    transferred: bool = False
    interrupted: bool = False


# ....................... #


@final
@attrs.define(slots=True, eq=False, repr=False)
class RetainedHandleLedger:
    """Identity-keyed live handles for one lifecycle owner (usually a generation)."""

    owner: object | None = None
    on_change: Callable[[RetainedHandle], None] | None = None
    handles: dict[int, RetainedHandle] = attrs.field(factory=dict, init=False)

    # ....................... #

    def track(
        self,
        resource: object,
        kind: str,
        release: Callable[[], Awaitable[bool]],
        *,
        description: str = "",
    ) -> RetainedHandle:
        """Register *resource* idempotently under its strong identity."""

        key = id(resource)
        existing = self.handles.get(key)

        if existing is not None and existing.resource is resource:
            return existing

        handle = RetainedHandle(
            kind=kind,
            resource=resource,
            release=release,
            token=self.owner,
            description=description or kind,
        )
        self.handles[key] = handle
        return handle

    # ....................... #

    def get(self, resource: object) -> RetainedHandle | None:
        """The live handle for *resource*, if still owned."""

        handle = self.handles.get(id(resource))
        return handle if handle is not None and handle.resource is resource else None

    # ....................... #

    def live(self, kind: str | None = None) -> list[RetainedHandle]:
        """A snapshot of live handles, optionally filtered by *kind*."""

        return [handle for handle in self.handles.values() if kind is None or handle.kind == kind]

    # ....................... #

    def has_live(self, kind: str | None = None) -> bool:
        """Whether any live handle (of *kind*) remains."""

        return any(kind is None or handle.kind == kind for handle in self.handles.values())

    # ....................... #

    def attempt(self, handle: RetainedHandle) -> asyncio.Task[bool]:
        """Run or reuse the shielded release continuation for *handle*."""

        current = self.handles.get(id(handle.resource))

        if current is not handle:
            return self._done(handle.confirmed or handle.transferred)

        task = handle.task

        if task is not None and not task.done():
            return task

        async def run() -> bool:
            try:
                released = await handle.release()

            except asyncio.CancelledError:
                handle.interrupted = True
                logger.warning("%s was interrupted", handle.description)
                return False

            except BaseException:  # pragma: no cover - close must never raise
                logger.warning("%s failed", handle.description, exc_info=True)
                return False

            if not released:
                return False

            self.confirm(handle)
            return True

        task = asyncio.create_task(run())
        handle.task = task
        return task

    # ....................... #

    def confirm(self, handle: RetainedHandle) -> bool:
        """Record confirmed release of *handle* and remove ownership."""

        current = self.handles.get(id(handle.resource))

        if current is not handle:
            handle.confirmed = True
            return False

        del self.handles[id(handle.resource)]
        handle.confirmed = True
        self._notify(handle)
        return True

    # ....................... #

    def transfer(self, handle: RetainedHandle) -> bool:
        """Hand ownership to a successful public caller without stopping it."""

        current = self.handles.get(id(handle.resource))

        if current is not handle:
            handle.transferred = True
            return False

        del self.handles[id(handle.resource)]
        handle.transferred = True
        self._notify(handle)
        return True

    # ....................... #

    async def drain(
        self,
        *,
        eligible: Callable[[RetainedHandle], bool] | None = None,
        on_failure: Callable[[RetainedHandle], None] | None = None,
    ) -> bool:
        """Attempt every eligible live handle independently until no progress.

        Ineligible handles (for example a purge obligation whose connection or
        channel is still live) stay retained and are re-checked after other
        releases make progress. Cancellation propagates while release tasks
        keep running; failed handles remain in the ledger.
        """

        while True:
            live = [handle for handle in self.live() if eligible is None or eligible(handle)]

            if not live:
                return not self.has_live()

            progressed = False

            for handle in live:
                if self.handles.get(id(handle.resource)) is not handle:
                    progressed = True
                    continue

                task = self.attempt(handle)

                try:
                    released = await asyncio.shield(task)

                except asyncio.CancelledError:
                    raise

                if released:
                    progressed = True

                elif on_failure is not None:
                    on_failure(handle)

            if not self.has_live():
                return True

            if not progressed:
                return False

    # ....................... #

    def _notify(self, handle: RetainedHandle) -> None:
        callback = self.on_change

        if callback is None:
            return

        try:
            callback(handle)

        except BaseException:  # pragma: no cover - notification is best effort
            logger.warning("retained-handle change callback failed", exc_info=True)

    # ....................... #

    @staticmethod
    def _done(value: bool) -> asyncio.Task[bool]:
        async def result() -> bool:
            return value

        return asyncio.create_task(result())
