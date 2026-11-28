"""Hear recorded durable runs over Postgres ``LISTEN``."""

from __future__ import annotations

import socket
from typing import Final, final

import attrs
import psycopg
from psycopg import sql
from pydantic import SecretStr

from forze.application.contracts.durable.function import DurableRunWake
from forze.base.primitives import current_entropy_source
from forze_postgres.adapters._logger import logger
from forze_postgres.execution.deps.configs.durable import DURABLE_RUN_WAKE_CHANNEL

# ----------------------- #

LISTENER_PREFIX: Final[str] = "forze-durable-wakes:"
"""How a listener's connection is named in ``pg_stat_activity``: one per recovery loop."""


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

    # ....................... #

    async def listen(self, wake: DurableRunWake) -> None:
        """Call *wake* with each announced run's function name until cancelled, after a
        ``wake(None)`` once listening; raise when the connection fails."""

        dsn = self.dsn.get_secret_value() if isinstance(self.dsn, SecretStr) else self.dsn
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
