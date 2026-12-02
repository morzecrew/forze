"""Mergeable, relative-error quantile sketch (DDSketch, Masson et al. VLDB 2019).

Where :class:`~forze.base.primitives.quantile.P2Quantile` tracks
a *single* quantile per estimator in five floats with no error guarantee, a
DDSketch tracks the *whole distribution* and answers any quantile with a bounded
**relative** error, and — crucially — two sketches over disjoint streams can be
**merged** into one sketch over the union. That makes it the right tool for
fleet-wide latency (combine per-replica sketches) and for reporting p50/p90/p99
from one structure, neither of which P² can do. It is not a P² replacement: for
a single-quantile in-process control loop (hedge delay, bulkhead congestion) P²
stays leaner.

The construction is a logarithmic bucketing: with relative accuracy ``alpha`` and
``gamma = (1 + alpha) / (1 - alpha)``, a positive value ``x`` lands in bucket
``key(x) = ceil(log_gamma(x))`` whose representative ``2 * gamma**key / (gamma + 1)``
is within ``alpha`` relative error of every value the bucket holds. Buckets are a
sparse ``{key: count}`` map plus a separate zero count; the map is capped at
``max_bins`` by **collapsing the lowest** keys (the smallest values), so the tail
that matters for latency keeps full accuracy under unbounded dynamic range.
"""

from __future__ import annotations

import math
import sys
from collections import deque
from collections.abc import Mapping

import attrs

from forze.base.exceptions import exc

# ----------------------- #

_DEFAULT_RELATIVE_ACCURACY = 0.01
"""1% relative error: p99 estimate within 1% of the true p99."""

_DEFAULT_MAX_BINS = 2048
"""Bucket-count cap. ~1k buckets already span a 1e9 dynamic range at 1% accuracy,
so this is a safety bound that collapsing rarely reaches in latency workloads."""

# ....................... #


@attrs.define(slots=True)
class DDSketch:
    """Streaming relative-error quantile sketch over non-negative values.

    Feed observations with :meth:`observe`; :meth:`quantile` answers any quantile
    in ``[0, 1]``, or ``None`` while the sketch is empty (matching the warm-up
    contract of :class:`P2Quantile`). :meth:`merge` folds another sketch (same
    ``relative_accuracy``) into this one, order-independently.
    """

    relative_accuracy: float = attrs.field(default=_DEFAULT_RELATIVE_ACCURACY)
    """Quantile error bound ``alpha`` in ``(0, 1)``: every estimate is within
    ``alpha`` relative error of the true value."""

    max_bins: int = attrs.field(default=_DEFAULT_MAX_BINS)
    """Maximum distinct buckets; the lowest are collapsed past this."""

    # ....................... #

    _gamma: float = attrs.field(default=0.0, init=False)
    _multiplier: float = attrs.field(default=0.0, init=False)
    _bins: dict[int, int] = attrs.field(factory=dict, init=False)
    _zero_count: int = attrs.field(default=0, init=False)
    _count: int = attrs.field(default=0, init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not 0.0 < self.relative_accuracy < 1.0:
            raise exc.configuration("DDSketch relative_accuracy must be in (0, 1)")

        if self.max_bins < 1:
            raise exc.configuration("DDSketch max_bins must be >= 1")

        self._gamma = (1.0 + self.relative_accuracy) / (1.0 - self.relative_accuracy)

        # Below about 1e-16, 1 ± alpha rounds to 1 and the log of gamma to zero. Small values
        # above that are legal but narrow what max_bins buckets span: about gamma ** max_bins,
        # past which the lowest buckets collapse and only the low quantiles lose the bound.
        if self._gamma <= 1.0:
            raise exc.configuration("DDSketch relative_accuracy is too small to represent")

        self._multiplier = 1.0 / math.log(self._gamma)

    # ....................... #

    @property
    def count(self) -> int:
        """Number of observations consumed."""

        return self._count

    # ....................... #

    def observe(self, x: float) -> None:
        """Consume one non-negative observation.

        ``x == 0`` is tracked in a dedicated zero bucket (its log is undefined);
        a negative ``x`` is a programming error for a latency/size sketch.
        """

        if not math.isfinite(x):
            raise exc.validation("DDSketch observations must be finite")

        if x < 0.0:
            raise exc.validation("DDSketch observations must be non-negative")

        self._count += 1

        if x == 0.0:
            self._zero_count += 1

            return

        key = self.index(x)
        self._bins[key] = self._bins.get(key, 0) + 1

        if len(self._bins) > self.max_bins:
            self._collapse_lowest()

    # ....................... #

    def index(self, x: float) -> int:
        """The bucket index a positive value maps to.

        Public so a distributed digest (e.g. a Redis-backed sketch) can bucket
        values identically and merge bin-for-bin with an in-process sketch of
        the same ``relative_accuracy``.
        """

        if x <= 0.0:
            raise exc.validation("DDSketch index requires a positive value")

        return math.ceil(math.log(x) * self._multiplier)

    # ....................... #

    def index_value(self, key: int) -> float:
        """The representative value of a bucket ``index`` (within ``relative_accuracy``)."""

        return self._bin_value(key)

    # ....................... #

    def _collapse_lowest(self) -> None:
        """Fold the smallest-key buckets into the next-smallest until within cap.

        Latency cares about the tail, so accuracy is sacrificed at the low end.
        A ``deque`` keeps each fold O(1) (a plain ``list.pop(0)`` shifts every
        remaining element, making a large merge-time collapse quadratic).
        """

        keys = deque(sorted(self._bins))

        while len(self._bins) > self.max_bins:
            lowest = keys.popleft()
            self._bins[keys[0]] += self._bins.pop(lowest)

    # ....................... #

    def _bin_value(self, key: int) -> float:
        """Representative value of a bucket: within ``relative_accuracy`` of its members.

        ``2 * gamma**key / (gamma + 1)``, computed via ``exp`` to stay stable
        across the full key range.
        """

        # The factor goes inside the exponent: it is under 1, so the top bucket stays finite
        # where the exponential alone would overflow and saturate past the error bound.
        try:
            return math.exp(key / self._multiplier + math.log(2.0 / (self._gamma + 1.0)))

        except OverflowError:  # the bucket holding the largest floats
            return sys.float_info.max

    # ....................... #

    def quantile(self, q: float) -> float | None:
        """The estimated ``q``-quantile, or ``None`` while the sketch is empty."""

        if not 0.0 <= q <= 1.0:
            raise exc.validation("DDSketch quantile q must be in [0, 1]")

        if self._count == 0:
            return None

        rank = q * (self._count - 1)

        if rank < self._zero_count:
            return 0.0

        cumulative = self._zero_count

        for key in sorted(self._bins):
            cumulative += self._bins[key]

            if cumulative > rank:
                return self._bin_value(key)

        # Floating-point slack at q == 1.0: fall back to the top bucket.
        return self._bin_value(max(self._bins))

    # ....................... #

    def merge(self, other: DDSketch) -> None:
        """Fold ``other`` into this sketch (in place); both must share ``relative_accuracy``."""

        if other.relative_accuracy != self.relative_accuracy:
            raise exc.configuration(
                "cannot merge DDSketch instances with different relative_accuracy"
            )

        if other.max_bins != self.max_bins:
            raise exc.configuration("cannot merge DDSketch instances with different max_bins")

        for key, cnt in other._bins.items():
            self._bins[key] = self._bins.get(key, 0) + cnt

        self._zero_count += other._zero_count
        self._count += other._count

        if len(self._bins) > self.max_bins:
            self._collapse_lowest()

    # ....................... #

    @classmethod
    def merged(cls, first: DDSketch, *rest: DDSketch) -> DDSketch:
        """A fresh sketch combining ``first`` and ``rest`` (order-independent)."""

        # Seed from a copy of ``first`` rather than merging it into an empty
        # sketch (which would walk its bins an extra time).
        out = cls(
            relative_accuracy=first.relative_accuracy,
            max_bins=first.max_bins,
        )
        out._bins = dict(first._bins)
        out._zero_count = first._zero_count
        out._count = first._count

        for sketch in rest:
            out.merge(sketch)

        return out

    # ....................... #

    def to_bins(self) -> tuple[int, dict[int, int]]:
        """The sketch's state as ``(zero_count, {bucket index: count})``, for storage.

        :meth:`from_bins` rebuilds an identical sketch from it, given the same
        ``relative_accuracy`` and ``max_bins``: the indexes mean nothing under another.
        """

        return self._zero_count, dict(self._bins)

    # ....................... #

    @classmethod
    def from_bins(
        cls,
        zero_count: int,
        bins: Mapping[int, int],
        *,
        relative_accuracy: float = _DEFAULT_RELATIVE_ACCURACY,
        max_bins: int = _DEFAULT_MAX_BINS,
    ) -> DDSketch:
        """Rebuild a sketch from :meth:`to_bins`: identical when *bins* holds at most
        ``max_bins`` buckets. Past that the lowest buckets are collapsed, as :meth:`observe`
        collapses them, and only the low quantiles lose the ``relative_accuracy`` bound.

        :raises CoreException: ``validation`` when a count is not an integer, the zero count
            is negative, a bucket count is not positive, or a bucket index lies outside what
            :meth:`index` can produce for a finite positive float.
        """

        out = cls(relative_accuracy=relative_accuracy, max_bins=max_bins)
        lowest, highest = out.index(5e-324), out.index(1.7976931348623157e308)

        def count_ok(count: object, *, least: int) -> bool:
            return isinstance(count, int) and not isinstance(count, bool) and count >= least

        if not count_ok(zero_count, least=0) or not all(
            isinstance(key, int)
            and not isinstance(key, bool)
            and lowest <= key <= highest
            and count_ok(count, least=1)
            for key, count in bins.items()
        ):
            raise exc.validation(
                "DDSketch bins hold positive integer counts at reachable indexes, and a "
                "non-negative integer zero count"
            )

        out._bins = dict(bins)
        out._zero_count = zero_count
        out._count = zero_count + sum(out._bins.values())

        if len(out._bins) > out.max_bins:
            out._collapse_lowest()

        return out


# ....................... #


@attrs.define(slots=True)
class WindowedDDSketch:
    """DDSketch with bounded staleness: two overlapping sketches, rotated.

    The same two-estimator rotation as
    :class:`~forze.base.primitives.quantile.WindowedP2Quantile`:
    every observation feeds both sketches, and every ``window`` observations the
    older one is dropped and a fresh one warms. Reads serve from the older
    sketch (between one and two windows of history), so a shifted distribution
    is reflected within at most ``2 * window`` observations instead of being
    averaged against all history.
    """

    relative_accuracy: float = attrs.field(default=_DEFAULT_RELATIVE_ACCURACY)
    """Quantile error bound ``alpha`` in ``(0, 1)`` (see :class:`DDSketch`)."""

    window: int = attrs.field(default=512)
    """Observations per rotation; staleness is bounded by ``2 * window``."""

    max_bins: int = attrs.field(default=_DEFAULT_MAX_BINS)
    """Per-sketch bucket cap (see :class:`DDSketch`)."""

    # ....................... #

    _old: DDSketch = attrs.field(
        default=attrs.Factory(
            lambda self: DDSketch(
                relative_accuracy=self.relative_accuracy,
                max_bins=self.max_bins,
            ),
            takes_self=True,
        ),
        init=False,
    )
    _young: DDSketch = attrs.field(
        default=attrs.Factory(
            lambda self: DDSketch(
                relative_accuracy=self.relative_accuracy,
                max_bins=self.max_bins,
            ),
            takes_self=True,
        ),
        init=False,
    )
    _since_rotation: int = attrs.field(default=0, init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.window < 1:
            raise exc.configuration("WindowedDDSketch window must be >= 1")

    # ....................... #

    def observe(self, x: float) -> None:
        """Consume one observation; rotate sketches at the window boundary."""

        self._old.observe(x)
        self._young.observe(x)
        self._since_rotation += 1

        if self._since_rotation >= self.window:
            self._old = self._young
            self._young = DDSketch(
                relative_accuracy=self.relative_accuracy,
                max_bins=self.max_bins,
            )
            self._since_rotation = 0

    # ....................... #

    def quantile(self, q: float) -> float | None:
        """The estimated ``q``-quantile over recent history, or ``None`` while empty."""

        return self._old.quantile(q)
