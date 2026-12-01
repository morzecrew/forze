"""A Postgres clock the test sets, for adapters that read the database clock.

A lease or a counter lifetime that runs on ``clock_timestamp()`` is decided by the database
clock, so a test that sleeps through a real lifetime asserts on the scheduler: a loaded
runner that takes longer than the lifetime between two statements fails it. Here functions
named ``clock_timestamp()``, ``statement_timestamp()`` and ``now()``, in a schema searched
before ``pg_catalog``, shadow the built-ins for the unqualified calls the adapters make, and
all read one instant from a table. The clock stands still between :meth:`PgClock.advance`
calls, so every lifetime check is exact.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from urllib.parse import quote
from uuid import uuid4

import attrs
from psycopg import sql

from forze_postgres.kernel.client import PostgresClient, PostgresConfig

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class PgClock:
    """A database clock that moves only when the test moves it."""

    client: PostgresClient
    """A client whose sessions read this clock; build the adapters under test on it."""

    admin: PostgresClient
    """The client that set the clock up, and moves it."""

    schema: str
    """The schema holding the clock table and the shadowing function."""

    # ....................... #

    async def advance(self, delta: timedelta) -> None:
        """Move the clock forward by *delta*, in elapsed seconds."""

        await self.admin.execute(
            sql.SQL("UPDATE {}.clock SET at = at + make_interval(secs => %s)").format(
                sql.Identifier(self.schema)
            ),
            [delta.total_seconds()],
        )


# ....................... #


@asynccontextmanager
async def pg_clock(
    admin: PostgresClient,
    dsn: str,
    *,
    start: str = "2027-01-01 00:00:00+00",
    time_zone: str | None = None,
) -> AsyncIterator[PgClock]:
    """A :class:`PgClock` at *start*, with a client whose sessions read it.

    :param admin: A client on the same database, to create the clock and move it.
    :param dsn: The database's DSN, for the client that reads the clock.
    :param start: The clock's first instant, as a ``timestamptz`` literal.
    :param time_zone: The reading client's session time zone, when it matters.
    """

    schema = f"clock_{uuid4().hex[:8]}"
    ident = sql.Identifier(schema)
    await admin.execute(sql.SQL("CREATE SCHEMA {}").format(ident))
    client: PostgresClient | None = None

    # From the schema on, so a setup that fails part-way leaves nothing behind.
    try:
        await admin.execute(
            sql.SQL("CREATE TABLE {}.clock (at timestamptz NOT NULL)").format(ident)
        )
        await admin.execute(
            sql.SQL("INSERT INTO {}.clock VALUES (%s::timestamptz)").format(ident), [start]
        )
        for name in ("clock_timestamp", "statement_timestamp", "now"):
            await admin.execute(
                sql.SQL(
                    "CREATE FUNCTION {schema}.{name}() RETURNS timestamptz "
                    "LANGUAGE sql AS $$ SELECT at FROM {schema}.clock $$"
                ).format(schema=ident, name=sql.Identifier(name))
            )

        options = f"-c search_path={schema},public,pg_catalog"

        if time_zone is not None:
            options += f" -c TimeZone={time_zone}"

        client = PostgresClient()
        await client.initialize(
            dsn=f"{dsn}?options={quote(options)}", config=PostgresConfig(min_size=1, max_size=2)
        )

        yield PgClock(client=client, admin=admin, schema=schema)

    finally:
        if client is not None:
            await client.close()

        await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(ident))
