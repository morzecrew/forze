"""Durations added to the database clock as elapsed time."""

from datetime import timedelta

from psycopg import sql

# ----------------------- #


def elapsed(name: str = "") -> sql.Composable:
    """A placeholder, *name* or positional, as an interval of seconds; bind it with
    :func:`seconds`.

    A ``timedelta`` bound as it is arrives as a day-based interval, which Postgres adds in the
    session's time zone, where a day across a DST change is 23 or 25 hours long. Seconds are
    always elapsed time.
    """

    return sql.SQL("make_interval(secs => {}::double precision)").format(sql.Placeholder(name))


def seconds(duration: timedelta | None) -> float | None:
    """*duration* in seconds, for a placeholder made by :func:`elapsed`; ``None`` stays."""

    return None if duration is None else duration.total_seconds()
