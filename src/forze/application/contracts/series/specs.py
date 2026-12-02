"""Specification of a series: its retention tiers, its summaries and its sealing."""

from datetime import timedelta
from typing import final

import attrs

from forze.base.exceptions import exc

from ..base import BaseSpec, EncryptionReach

# ----------------------- #

RAW_TIER = 0
"""Tier id of the raw rows, one per round. A rollup tier's id is its step in seconds."""

_SECOND = timedelta(seconds=1)

MIN_RELATIVE_ACCURACY = 0.01
"""The finest accuracy a series takes: 2,048 sketch buckets then span a ratio of about 10^17."""

# ....................... #


def _whole_seconds(value: timedelta, what: str) -> int:
    if value < _SECOND or value % _SECOND:
        raise exc.configuration(
            f"SeriesSpec {what} must be a whole number of seconds, at least one"
        )

    return value // _SECOND


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesTier:
    """A rollup tier: one bucket per ``step``, each kept for ``keep``."""

    step: timedelta
    """Bucket width; a whole number of seconds."""

    keep: timedelta
    """How long a bucket is kept, counted from its start."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesSpec(BaseSpec):
    """A series: rounds of ``{key: number}``, kept raw and rolled up into coarser tiers.

    Every round is one raw row, kept ``raw_keep``. Finished buckets roll up into each tier of
    ``rollups`` in turn, finest first; a rollup keeps each key's count, sum, max and a
    :class:`~forze.base.primitives.DDSketch`, so quantiles stay within ``relative_accuracy``
    when buckets, tiers or keys merge.

    With ``encryption="at_rest"`` (the default) every row is sealed by the keyring, and a port
    built for this spec with no keyring wired is refused; ``"none"`` stores rows unsealed, for
    a deployment that seals at another layer.
    """

    raw_keep: timedelta = timedelta(days=7)
    """How long a raw row is kept."""

    rollups: tuple[SeriesTier, ...] = (
        SeriesTier(step=timedelta(hours=1), keep=timedelta(days=90)),
    )
    """Rollup tiers, finest first. Each step is a whole multiple of the one before, at least
    twice it, and each tier keeps longer than the one before."""

    quantiles: tuple[float, ...] = (0.5, 0.9)
    """The quantiles each :class:`~forze.application.contracts.series.Bucket` reports."""

    relative_accuracy: float = 0.05
    """The sketch's relative error bound: a reported quantile is within this fraction of
    the true one, at least 0.01. It holds while a key's sketch spans at most 2,048 distinct
    buckets, that is values whose smallest and largest differ by a ratio under about 10^89 at
    0.05 (10^17 at 0.01); past that the lowest buckets collapse and only the low quantiles lose
    the bound."""

    encryption: EncryptionReach = "at_rest"
    """``"at_rest"`` seals every row through the keyring; ``"none"`` stores rows unsealed.
    ``"end_to_end"`` is refused: nothing reads a row but the store itself."""

    max_steps: int = 5_000
    """The most steps one read may span."""

    catch_up: int = 24
    """Buckets one compaction call rolls up per tier, at most."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.encryption == "end_to_end":
            raise exc.configuration(
                f"SeriesSpec {self.name!r}: encryption 'end_to_end' has no consumer past the "
                "store; use 'at_rest' or 'none'",
            )

        raw_keep = _whole_seconds(self.raw_keep, "raw_keep")
        # Raw rounds are a second apart at the finest, so a first rollup step starts at two.
        previous_step, previous_keep = 1, raw_keep

        for tier in self.rollups:
            step = _whole_seconds(tier.step, "rollup step")
            keep = _whole_seconds(tier.keep, "rollup keep")

            if step < 2 * previous_step or step % previous_step:
                raise exc.configuration(
                    f"SeriesSpec {self.name!r}: each rollup step must be a whole multiple of "
                    "the one before, at least twice it; the step is the tier's id",
                )

            if previous_keep < step:
                raise exc.configuration(
                    f"SeriesSpec {self.name!r}: a tier must keep at least one bucket of the "
                    "tier after it",
                )

            if keep <= previous_keep:
                raise exc.configuration(
                    f"SeriesSpec {self.name!r}: each rollup tier must keep longer than the one "
                    "before it",
                )

            previous_step, previous_keep = step, keep

        if not self.quantiles or any(not 0.0 < q < 1.0 for q in self.quantiles):
            raise exc.configuration(f"SeriesSpec {self.name!r}: quantiles must lie in (0, 1)")

        # Below 0.01 the sketch's 2,048 buckets span a ratio under 10^17, and realistic values
        # start collapsing the low quantiles; 0.01 is also the sketch's own default.
        if not MIN_RELATIVE_ACCURACY <= self.relative_accuracy < 1.0:
            raise exc.configuration(
                f"SeriesSpec {self.name!r}: relative_accuracy must lie in "
                f"[{MIN_RELATIVE_ACCURACY}, 1)"
            )

        if any(
            isinstance(limit, bool) or not isinstance(limit, int) or limit < 1
            for limit in (self.max_steps, self.catch_up)
        ):
            raise exc.configuration(
                f"SeriesSpec {self.name!r}: max_steps and catch_up must be integers, at least 1"
            )

    # ....................... #

    @property
    def seals(self) -> bool:
        """Whether rows are sealed through the keyring."""

        return self.encryption != "none"

    # ....................... #

    @property
    def tiers(self) -> tuple[int, ...]:
        """Tier ids, finest first: :data:`RAW_TIER`, then each rollup step in seconds."""

        return (RAW_TIER, *(tier.step // _SECOND for tier in self.rollups))

    # ....................... #

    def keep_of(self, tier: int) -> int:
        """How long *tier* keeps a row, in seconds."""

        if tier == RAW_TIER:
            return self.raw_keep // _SECOND

        for rollup in self.rollups:
            if rollup.step // _SECOND == tier:
                return rollup.keep // _SECOND

        raise exc.internal(f"SeriesSpec {self.name!r} has no tier {tier}")
