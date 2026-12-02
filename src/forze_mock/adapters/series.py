"""In-memory rows of a series."""

import heapq
from typing import final

import attrs

from forze.application.integrations.series import CANARY_TIER, SeriesStoreState
from forze_mock.state import MockState

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MockSeriesRows:
    """One series' rows in :class:`MockState`; setting the store aside keeps them in
    ``series_set_aside`` and starts empty."""

    state_store: MockState
    name: str

    # ....................... #

    @property
    def state(self) -> SeriesStoreState:
        with self.state_store.lock:
            state = self.state_store.series_states.states.setdefault(self.name, SeriesStoreState())

            # A reset or a restore emptied the store under a probe: probe again.
            if state.probed is not None and (CANARY_TIER, 0) not in self._rows():
                state.forget()

            return state

    # ....................... #

    def _rows(self) -> dict[tuple[int, int], bytes]:
        return self.state_store.series_rows.setdefault(self.name, {})

    # ....................... #

    async def verify(self) -> str | None:
        return None

    # ....................... #

    async def set_aside(self, reason: str) -> None:
        with self.state_store.lock:
            rows = self.state_store.series_rows.pop(self.name, {})
            aside = self.state_store.series_quarantine.pop(self.name, {})
            self.state_store.series_set_aside.setdefault(self.name, []).append(
                (reason, rows, aside)
            )

    # ....................... #

    async def get(self, tier: int, at: int) -> bytes | None:
        with self.state_store.lock:
            return self._rows().get((tier, at))

    # ....................... #

    async def insert(self, tier: int, at: int, blob: bytes) -> bool:
        with self.state_store.lock:
            rows = self._rows()

            if (tier, at) in rows:
                return False

            rows[tier, at] = blob

            return True

    # ....................... #

    async def replace(self, tier: int, at: int, blob: bytes) -> bool:
        with self.state_store.lock:
            rows = self._rows()

            if (tier, at) not in rows:
                return False

            rows[tier, at] = blob

            return True

    # ....................... #

    async def rows(
        self,
        tier: int,
        start: int,
        end: int,
        *,
        limit: int | None = None,
    ) -> list[tuple[int, bytes]]:
        with self.state_store.lock:
            matches = [
                (at, blob)
                for (t, at), blob in self._rows().items()
                if t == tier and start <= at < end
            ]

        return sorted(matches) if limit is None else heapq.nsmallest(limit, matches)

    # ....................... #

    async def bounds(self, tier: int) -> tuple[int, int] | None:
        with self.state_store.lock:
            aside = self.state_store.series_quarantine.get(self.name, {})
            ats = [at for t, at in (*self._rows(), *aside) if t == tier]

        return (min(ats), max(ats)) if ats else None

    # ....................... #

    async def holds_rows(self) -> bool:
        with self.state_store.lock:
            aside = self.state_store.series_quarantine.get(self.name, {})

            return any(t != CANARY_TIER for t, _ in (*self._rows(), *aside))

    # ....................... #

    async def delete_before(self, tier: int, at: int) -> int:
        with self.state_store.lock:
            rows = self._rows()
            gone = [key for key in rows if key[0] == tier and key[1] < at]

            for key in gone:
                del rows[key]

            aside = self.state_store.series_quarantine.get(self.name, {})

            for key in [key for key in aside if key[0] == tier and key[1] < at]:
                del aside[key]

        return len(gone)

    # ....................... #

    async def quarantined(
        self,
        tier: int,
        start: int,
        end: int,
        *,
        limit: int | None = None,
    ) -> list[int]:
        with self.state_store.lock:
            aside = self.state_store.series_quarantine.get(self.name, {})
            matches = [at for t, at in aside if t == tier and start <= at < end]

        return sorted(matches) if limit is None else heapq.nsmallest(limit, matches)

    # ....................... #

    async def quarantine(self, tier: int, at: int, code: str) -> bool:
        with self.state_store.lock:
            blob = self._rows().pop((tier, at), None)

            if blob is None:
                return False

            self.state_store.series_quarantine.setdefault(self.name, {})[tier, at] = (blob, code)

            return True
