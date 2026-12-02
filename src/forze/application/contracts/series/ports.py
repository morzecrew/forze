"""Ports of a series: append rounds, read step summaries, compact and re-encrypt.

**Semantics every backend agrees on**, pinned by the shared conformance battery:

- a round is ``{key: value}`` at a second: keys are non-empty strings of at most 256
  characters, values finite and non-negative, and a round holds at most 10,000 points;
- a second holds one round: a second ``append`` at it is refused (``conflict``,
  ``core.series.point_exists``), as is one in a bucket already rolled up
  (``core.series.point_late``), since the rollup would never see it;
- a read's ``start`` and ``end`` are multiples of its ``step``, and a step no tier serves
  over the whole range is refused (``core.series.step_unserved``) rather than answered in
  part; buckets with no values are left out;
- a stored row that does not open is never skipped: a read raises ``internal``
  (``core.series.row_unreadable``), and compaction or :meth:`SeriesAdminPort.reencrypt`
  moves it into the store's quarantine (only ``reencrypt`` reaches the coarsest tier's rows);
- with sealing on, every call refuses with the keyring's ``core.crypto.locked`` while the
  keys are locked.
"""

from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timedelta
from typing import Protocol, runtime_checkable

from .value_objects import Bucket, CompactReport, SeriesReencryptReport

# ----------------------- #


@runtime_checkable
class SeriesCommandPort(Protocol):
    """Append rounds to a series."""

    def append(self, at: datetime, points: Mapping[str, float]) -> Awaitable[None]:
        """Store one round at *at*, truncated to the second, then run one bounded compaction.

        The round is stored once this returns; a compaction that fails afterwards is logged
        and left for the next call.

        :param at: An aware datetime.
        :param points: Key to value.
        :raises CoreException: ``validation`` for a naive *at*, a bad key or value, or too
            many points; ``conflict`` (``core.series.point_exists`` or
            ``core.series.point_late``).
        """

        ...  # pragma: no cover


# ....................... #


@runtime_checkable
class SeriesQueryPort(Protocol):
    """Read a series back as step summaries."""

    def range(
        self,
        select: Callable[[str], str | None],
        start: datetime,
        end: datetime,
        step: timedelta,
    ) -> Awaitable[dict[str, list[Bucket]]]:
        """Each selected series' buckets of *step* in ``[start, end)``, sorted by time.

        :param select: Maps each stored key to the name of the series it belongs to, or
            ``None`` to leave it out. Keys mapped to one name merge their values.
        :raises CoreException: ``validation`` for naive or unaligned bounds, a step that is
            not a whole number of seconds, more than ``max_steps`` steps, or a step no tier
            serves over the range (``core.series.step_unserved``); ``internal``
            (``core.series.row_unreadable``) for a row that does not open.
        """

        ...  # pragma: no cover


# ....................... #


@runtime_checkable
class SeriesAdminPort(Protocol):
    """Run a series' maintenance on demand."""

    def compact(self, now: datetime) -> Awaitable[CompactReport]:
        """Roll up the buckets finished by *now*, at most ``catch_up`` per tier, and drop what
        is past each tier's ``keep``.
        """

        ...  # pragma: no cover

    def reencrypt(self, *, chunk_size: int = 500) -> Awaitable[SeriesReencryptReport]:
        """Re-seal every row under the keyring's current key; a row that does not open or
        decode is moved into the quarantine instead. An unsealed series rewrites nothing but is
        swept the same way, so an unreadable row compaction will not revisit can still be
        quarantined.
        """

        ...  # pragma: no cover
