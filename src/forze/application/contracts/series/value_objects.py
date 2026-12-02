"""Values a series hands back: one step's summary, and what a compaction did."""

from collections.abc import Mapping
from datetime import datetime
from typing import final

import attrs

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Bucket:
    """One series' values in one step."""

    at: datetime
    """The step's start, in UTC, a multiple of the step since the Unix epoch."""

    n: int
    """How many values the step holds."""

    mean: float
    """Their mean."""

    max: float
    """Their largest."""

    quantiles: Mapping[float, float]
    """The spec's quantiles, each within its ``relative_accuracy`` of the true one and never
    above :attr:`max`. The bound holds while a key's sketch spans at most 2,048 distinct
    buckets (see :attr:`SeriesSpec.relative_accuracy`); past that only low quantiles lose it."""

    missing: int = 0
    """Rows of this step moved into the store's quarantine because they did not open, from
    any key: ``0`` means the summary covers every row stored for the step."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CompactReport:
    """What one compaction call did, per tier id (``0`` is raw, else the step in seconds)."""

    rolled: Mapping[int, int]
    """Rows each rollup tier gained."""

    dropped: Mapping[int, int]
    """Rows each tier deleted past its ``keep``."""

    quarantined: Mapping[int, int]
    """Rows of each tier moved aside because they did not open."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesReencryptReport:
    """What one re-encryption pass did."""

    rewritten: int
    """Rows re-sealed under the current key."""

    skipped_missing: int
    """Rows listed but deleted by compaction before the pass reached them."""

    quarantined: int
    """Rows moved aside because they did not open."""
