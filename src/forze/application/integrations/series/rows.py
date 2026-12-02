"""What a series adapter stores: rows ``(tier, at, blob)`` of one series, nothing else.

Sealing, rollup, retention and read planning live in :class:`SeriesEngine`, shared by every
adapter; an adapter implements :class:`SeriesRowStore` and keeps one
:class:`SeriesStoreState` per store alive for as long as the store is.
"""

import asyncio
from typing import Protocol, final

import attrs

# ----------------------- #

CANARY_TIER = -1
"""Tier id of the store's canary row, at second ``0``."""

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class SeriesStoreState:
    """The engine's state for one store, held by the adapter beside the store itself."""

    lock: asyncio.Lock = attrs.field(factory=asyncio.Lock)
    """Serializes appends and compactions, so no round lands in a bucket being rolled up."""

    probed: object | None = None
    """The shape the canary was last found to match, since the last lock of the keys; a spec
    of another shape probes again, and is refused."""

    hooked: bool = False
    """Whether :meth:`forget` is registered with a lockable key backend."""

    epoch: int = 0
    """How many times :meth:`forget` has run: a probe that saw it change does not count."""

    # ....................... #

    def forget(self) -> None:
        """Probe again before the next call: the keys locked, and may come back different."""

        self.probed = None
        self.epoch += 1


# ....................... #


class SeriesRowStore(Protocol):
    """Rows of one series. Each method is atomic on its own; none spans a transaction."""

    @property
    def state(self) -> SeriesStoreState:
        """The engine's state for this store."""

        ...  # pragma: no cover

    async def verify(self) -> str | None:
        """Check the store's own integrity: ``None`` when sound, else what is wrong."""

        ...  # pragma: no cover

    async def set_aside(self, reason: str) -> None:
        """Move the store out of the way, keeping its data, and start an empty one.

        :raises CoreException: ``unavailable`` (``core.series.store_unavailable``) when the
            store can be neither set aside nor started anew.
        """

        ...  # pragma: no cover

    async def get(self, tier: int, at: int) -> bytes | None:
        """The blob at ``(tier, at)``, or ``None``."""

        ...  # pragma: no cover

    async def insert(self, tier: int, at: int, blob: bytes) -> bool:
        """Insert a row; ``False``, changing nothing, when ``(tier, at)`` exists."""

        ...  # pragma: no cover

    async def replace(self, tier: int, at: int, blob: bytes) -> bool:
        """Replace a row's blob; ``False`` when ``(tier, at)`` does not exist."""

        ...  # pragma: no cover

    async def rows(
        self,
        tier: int,
        start: int,
        end: int,
        *,
        limit: int | None = None,
    ) -> list[tuple[int, bytes]]:
        """Rows of *tier* with ``start <= at < end``, oldest first, at most *limit*."""

        ...  # pragma: no cover

    async def bounds(self, tier: int) -> tuple[int, int] | None:
        """``(oldest at, newest at)`` of *tier*'s rows, quarantined ones included, or ``None``
        when it holds neither: a row moved aside still marks how far the tier has reached."""

        ...  # pragma: no cover

    async def holds_rows(self) -> bool:
        """Whether the store holds any row besides the canary, live or quarantined."""

        ...  # pragma: no cover

    async def delete_before(self, tier: int, at: int) -> int:
        """Delete the rows of *tier* older than *at*, and its quarantined rows older than *at*
        with them; return how many rows (not quarantined ones) went."""

        ...  # pragma: no cover

    async def quarantined(
        self,
        tier: int,
        start: int,
        end: int,
        *,
        limit: int | None = None,
    ) -> list[int]:
        """The seconds of *tier*'s quarantined rows with ``start <= at < end``, oldest first,
        at most *limit*."""

        ...  # pragma: no cover

    async def quarantine(self, tier: int, at: int, code: str) -> bool:
        """Move a row, unchanged, into the store's quarantine with *code*; ``False`` when it
        does not exist."""

        ...  # pragma: no cover
