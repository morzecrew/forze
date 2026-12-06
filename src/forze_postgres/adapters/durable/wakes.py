"""Hear recorded durable runs over Postgres ``LISTEN``."""

from __future__ import annotations

import asyncio
import socket
from typing import Final, final

import attrs
import psycopg
from psycopg import sql
from pydantic import SecretStr

from forze.application.contracts.durable.function import DurableRunWake
from forze.application.contracts.transport import DEFAULT_TRANSPORT_GUARD, TransportGuard
from forze.base.primitives import OnceCell, current_entropy_source
from forze_postgres.adapters._logger import logger
from forze_postgres.execution.deps.configs.durable import DURABLE_RUN_WAKE_CHANNEL
from forze_postgres.kernel import transport
from forze_postgres.kernel.client import RoutedPostgresClient

# ----------------------- #

LISTENER_PREFIX: Final[str] = "forze-durable-wakes:"
"""How a listener's connection is named in ``pg_stat_activity``: one per recovery loop."""

_ROUTE_RETRY_FIRST: Final[float] = 1.0
"""Seconds before a routed database's listener listens again after failing."""

_ROUTE_RETRY_MAX: Final[float] = 30.0
"""The longest a routed database's listener waits between attempts."""


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresDurableRunWakes:
    """Hear each run a :class:`~forze_postgres.adapters.durable.PostgresDurableRunStore`
    announces on *channel* (its config's ``wake_channel``), from every process.

    Listens on a connection of its own, outside any pool: a pooled connection is handed to
    the next statement between uses, and a ``LISTEN`` lasts only as long as its session. A
    transaction-pooling proxy (PgBouncer in ``transaction`` mode) cannot carry it either, so
    point *dsn* at Postgres itself, or at a session-pooled endpoint.

    The connection sends nothing while it waits, so libpq's keepalives probe it: a peer
    that vanished is found within about a minute, and the recovery loop listens again.
    """

    dsn: str | SecretStr
    """Where to listen: the database the run store writes to."""

    channel: str = DURABLE_RUN_WAKE_CHANNEL
    """The channel the run store announces on."""

    transport_guard: TransportGuard | None = attrs.field(default=None, eq=False)
    """The guard the connection is admitted with before it opens. ``None`` takes the one the
    durable recovery step binds from the runtime, else reports and never refuses."""

    transport_target: str = "forze_postgres:durable_wakes"
    """The target the connection is judged under."""

    _bound_guard: OnceCell[TransportGuard] = attrs.field(
        factory=OnceCell, init=False, eq=False, repr=False
    )

    # ....................... #

    def bind_transport_guard(self, guard: TransportGuard) -> None:
        """Admit the connection with *guard* unless one was given at construction."""

        self._bound_guard.set(guard)

    # ....................... #

    async def listen(self, wake: DurableRunWake) -> None:
        """Call *wake* with each announced run's function name until cancelled, after a
        ``wake(None)`` once listening; raise when the connection fails."""

        dsn = self.dsn.get_secret_value() if isinstance(self.dsn, SecretStr) else self.dsn
        guard = self.transport_guard or self._bound_guard.peek() or DEFAULT_TRANSPORT_GUARD
        dsn = transport.apply(dsn, guard.policy)
        guard.admit(transport.leg(dsn, target=self.transport_target))
        tag = current_entropy_source().uuid4().hex[:6]
        # Postgres keeps the first 63 bytes of an application name.
        name = f"{LISTENER_PREFIX}{tag}:{socket.gethostname()}"[:63]

        # Probe after 30 s of silence, every 10 s, and give up after three.
        async with await psycopg.AsyncConnection.connect(
            dsn,
            autocommit=True,
            application_name=name,
            keepalives=1,
            keepalives_idle=30,
            keepalives_interval=10,
            keepalives_count=3,
        ) as conn:
            await conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(self.channel)))
            logger.info("Listening for durable runs", channel=self.channel, connection=name)
            # Whatever was recorded before this point was announced to nobody.
            wake(None)

            async for note in conn.notifies():
                wake(note.payload or None)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class RoutedPostgresDurableRunWakes:
    """Hear each announced run on every database a :class:`RoutedPostgresClient` routes to.

    ``NOTIFY`` reaches the listeners of one database only, and a routed store writes each
    tenant's runs to that tenant's database. This listens on each distinct database the
    client has a pool open for, through one :class:`PostgresDurableRunWakes` per DSN: it
    starts listening when the client opens the first pool on a DSN, and stops when it
    disposes the last one, on eviction included. A database whose pool is closed is not
    heard until a routed call opens it again, the recovery sweep's included; its runs
    meanwhile start on the interval.

    A database's listener that fails listens again after a backoff, on its own; the others
    keep hearing theirs. One that listens again after failing wakes the loop to sweep.
    """

    client: RoutedPostgresClient
    """The routed client the run store writes through."""

    channel: str = DURABLE_RUN_WAKE_CHANNEL
    """The channel the run store announces on, the same in every database."""

    # ....................... #

    async def listen(self, wake: DurableRunWake) -> None:
        """Call *wake* with each run announced on any routed database until cancelled."""

        listening: dict[str, tuple[int, asyncio.Task[None]]] = {}

        def opened(dsn: str) -> None:
            pools, task = listening.get(dsn, (0, None))

            if task is None:
                task = asyncio.create_task(self._listen_to(dsn, wake), name="durable-wakes")

            listening[dsn] = (pools + 1, task)

        def closed(dsn: str) -> None:
            pools, task = listening.pop(dsn, (0, None))

            if pools > 1 and task is not None:
                listening[dsn] = (pools - 1, task)

            elif task is not None:
                task.cancel()

        unwatch = self.client.watch_routes(opened, closed)

        try:
            # Listening to whatever is open now. Inside, so a callback that fails here still
            # unwatches and stops the listeners the watch started.
            wake(None)
            await asyncio.Event().wait()

        finally:
            unwatch()
            tasks = [task for _, task in listening.values()]

            for task in tasks:
                task.cancel()

            await asyncio.gather(*tasks, return_exceptions=True)

    # ....................... #

    async def _listen_to(self, dsn: str, wake: DurableRunWake) -> None:
        """Keep listening on one routed database, again after a backoff each time it fails.

        Its first start asks for no sweep: a routed call opened the pool that started it,
        the sweep's as a rule, and that call is on this database already. Asking anyway
        would have every sweep that opens a pool start another, without end when the
        sweep's tenants outnumber the client's pools. Any start after a failed attempt
        does ask, for what was announced while it was not listening, a first attempt
        that could not connect included.
        """

        # The routed client admitted this database's leg; the listener is judged as it was.
        source = PostgresDurableRunWakes(
            dsn=dsn,
            channel=self.channel,
            transport_guard=self.client.transport_guard or DEFAULT_TRANSPORT_GUARD,
            transport_target=self.client.leg_target,
        )
        backoff = _ROUTE_RETRY_FIRST
        # Only a first attempt that gets to listen starts quietly: one that failed first
        # left a gap nobody listened through, whether or not it ever listened.
        quiet = True

        def heard(name: str | None) -> None:
            nonlocal quiet

            if name is None and quiet:
                quiet = False
                return

            wake(name)

        while True:
            try:
                await source.listen(heard)

            except asyncio.CancelledError:
                raise

            except Exception:
                logger.exception(
                    "Durable wake listener on a routed database failed; listening again",
                    channel=self.channel,
                )

            quiet = False
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, _ROUTE_RETRY_MAX)
