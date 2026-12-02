"""How a series row is encoded and sealed: compact JSON, ``zlib``, then the keyring."""

import json
import math
import zlib
from collections.abc import Mapping, Sequence
from typing import Any, Final, final

import attrs

from forze.application.contracts.crypto import BytesCipherPort
from forze.application.contracts.series import SERIES_ROW_UNREADABLE_CODE
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import DDSketch

# ----------------------- #

CANARY_MARKER: Final = "forze-series-v1"
"""What marks a payload as a series store's canary."""

# ....................... #


def series_aad(name: str, tier: int, at: int) -> bytes:
    """The associated data binding a row to its series, tier and second."""

    return f"forze/series/v1/{name}/{tier}/{at}".encode()


# ....................... #


def unopenable(error: BaseException) -> bool:
    """Whether *error* says a row does not open: tampered, damaged, or sealed under a key
    that is gone. Other failures, such as locked keys or an unreachable backend, are not."""

    return isinstance(error, CoreException) and error.kind in (
        ExceptionKind.VALIDATION,
        ExceptionKind.NOT_FOUND,
    )


# ....................... #


def _undecodable(what: str) -> CoreException:
    return exc.validation(f"Series row does not decode: {what}", code=SERIES_ROW_UNREADABLE_CODE)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesCodec:
    """Seals and opens one series' rows; unsealed when *cipher* is ``None``."""

    name: str
    cipher: BytesCipherPort | None

    # ....................... #

    async def seal(self, tier: int, at: int, payload: bytes) -> bytes:
        packed = zlib.compress(payload)

        if self.cipher is None:
            return packed

        return await self.cipher.encrypt(packed, tenant=None, aad=series_aad(self.name, tier, at))

    # ....................... #

    async def open(self, tier: int, at: int, blob: bytes) -> bytes:
        """The payload of a row.

        :raises CoreException: ``validation`` when the row does not open or decode, as the
            keyring raises it for a tampered or misplaced envelope.
        """

        packed = (
            blob
            if self.cipher is None
            else await self.cipher.decrypt(blob, aad=series_aad(self.name, tier, at))
        )

        try:
            return zlib.decompress(packed)

        except zlib.error:
            raise _undecodable("not zlib data") from None


# ....................... #


def encode_round(points: Mapping[str, float]) -> bytes:
    return json.dumps(dict(points), separators=(",", ":"), allow_nan=False).encode()


# ....................... #


def decode_round(payload: bytes) -> dict[str, float]:
    data = _loads(payload)

    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in data.values()):
        raise _undecodable("a round holds a value that is not a number")

    return {str(k): float(v) for k, v in data.items()}


# ....................... #


def _loads(payload: bytes) -> dict[str, Any]:
    try:
        data = json.loads(payload)

    except ValueError:
        raise _undecodable("not JSON") from None

    if not isinstance(data, dict):
        raise _undecodable("not an object")

    return data


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class Summary:
    """One key's values in one bucket: count, sum, max and a sketch."""

    n: int
    total: float
    max: float
    sketch: DDSketch

    # ....................... #

    @classmethod
    def of(cls, value: float, *, relative_accuracy: float) -> "Summary":
        sketch = DDSketch(relative_accuracy=relative_accuracy)
        sketch.observe(value)

        return cls(n=1, total=value, max=value, sketch=sketch)

    # ....................... #

    def merge(self, other: "Summary") -> None:
        self.n += other.n
        self.total += other.total
        self.max = max(self.max, other.max)
        self.sketch.merge(other.sketch)


# ....................... #


def encode_canary(steps: Sequence[int], relative_accuracy: float) -> bytes:
    """The canary's payload: the marker and the store's shape."""

    shape = {"v": CANARY_MARKER, "steps": list(steps), "relative_accuracy": relative_accuracy}

    return json.dumps(shape, separators=(",", ":")).encode()


# ....................... #


def decode_canary(payload: bytes) -> tuple[list[int], float]:
    """The store's shape from its canary: ``(rollup steps, relative accuracy)``.

    :raises CoreException: ``validation`` when the payload is not a canary.
    """

    data = _loads(payload)
    steps, accuracy = data.get("steps"), data.get("relative_accuracy")

    if (
        data.get("v") != CANARY_MARKER
        or not isinstance(steps, list)
        or not all(isinstance(step, int) for step in steps)
        or not isinstance(accuracy, float)
    ):
        raise _undecodable("not a series canary")

    return steps, accuracy


# ....................... #


def encode_rollup(summaries: Mapping[str, Summary], missing: int = 0) -> bytes:
    out: dict[str, list[Any]] = {}

    for key, s in summaries.items():
        zero, bins = s.sketch.to_bins()
        out[key] = [s.n, s.total, s.max, zero, {str(b): c for b, c in bins.items()}]

    return json.dumps({"m": missing, "s": out}, separators=(",", ":"), allow_nan=False).encode()


# ....................... #


def decode_rollup(payload: bytes, *, relative_accuracy: float) -> tuple[int, dict[str, Summary]]:
    """A rollup's ``(missing, summaries)``: rows of its bucket moved aside, and each key's summary."""

    data = _loads(payload)
    missing, entries = data.get("m"), data.get("s")

    if not isinstance(missing, int) or isinstance(missing, bool) or missing < 0:
        raise _undecodable("a rollup's missing count is malformed")

    if not isinstance(entries, dict):
        raise _undecodable("a rollup's summaries are malformed")

    out: dict[str, Summary] = {}

    for key, item in entries.items():
        try:
            n, total, top, zero, bins = item
            sketch = DDSketch.from_bins(
                int(zero),
                {int(b): int(c) for b, c in bins.items()},
                relative_accuracy=relative_accuracy,
            )
            summary = Summary(n=int(n), total=float(total), max=float(top), sketch=sketch)

        except (TypeError, ValueError, AttributeError, CoreException):
            raise _undecodable(f"a rollup entry for {key!r} is malformed") from None

        if summary.n != sketch.count or not math.isfinite(summary.total):
            raise _undecodable(f"a rollup entry for {key!r} is inconsistent")

        out[str(key)] = summary

    return missing, out
