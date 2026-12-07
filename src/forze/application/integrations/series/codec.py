"""How a series row is encoded and sealed: compact JSON, ``zlib``, then the keyring."""

import json
import math
import zlib
from collections.abc import Mapping, Sequence
from typing import Any, Final, final

import attrs

from forze.application.contracts.crypto import BytesCipherPort
from forze.application.contracts.series import SERIES_ROW_UNREADABLE_CODE
from forze.application.integrations.crypto.census import current_census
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


_KEY_GONE_CODES: Final = frozenset({"core.crypto.master_key_unknown"})
"""``not_found`` codes that say the key itself is gone, not that a backend is unreachable."""

_KEY_NOT_DECLARED_CODE: Final = "core.crypto.key_id_unauthorized"
"""The keyring refused a key id the key directory does not name for the deployment: fixed by
declaring it (a previous key), so it moves nothing aside."""

# ....................... #


def unopenable(error: BaseException) -> bool:
    """Whether *error* says a row does not open: tampered, damaged, or sealed under a key
    that is gone.

    That is a ``validation`` failure (an envelope that does not authenticate, a misplaced or
    malformed row), or the local KMS's ``core.crypto.master_key_unknown``. Every other failure,
    including locked keys, a key id the key directory does not name for the deployment, and a
    backend's ``not_found`` or ``infrastructure`` for an unreachable key, is not: it
    propagates and moves nothing.
    """

    if not isinstance(error, CoreException) or error.code == _KEY_NOT_DECLARED_CODE:
        return False

    return error.kind is ExceptionKind.VALIDATION or error.code in _KEY_GONE_CODES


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

        if self.cipher is None:
            packed = blob

        else:
            if (census := current_census()) is not None:
                census.reader(self.name, self.cipher)
                census.blob(self.name, blob)

            packed = await self.cipher.decrypt(
                blob, aad=series_aad(self.name, tier, at), tenant=None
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

    try:
        values = {str(k): series_value(v) for k, v in data.items()}

    except (TypeError, ValueError, OverflowError):
        raise _undecodable(
            "a round holds a value that is not a finite, non-negative number"
        ) from None

    return values


# ....................... #


def series_value(raw: object) -> float:
    """*raw* as a value a series holds: a finite, non-negative float.

    :raises TypeError: not a number (a ``bool`` is not one).
    :raises ValueError: not finite, or negative.
    :raises OverflowError: an integer past the float range.
    """

    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise TypeError(raw)

    value = float(raw)  # OverflowError for an integer past the float range

    if not math.isfinite(value) or value < 0:
        raise ValueError(raw)

    return value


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
    """One key's values in one bucket: count, mean, max and a sketch.

    The mean is kept rather than the sum: values are non-negative, so a weighted merge of two
    means never overflows, where a sum of large values can.
    """

    n: int
    mean: float
    max: float
    sketch: DDSketch

    # ....................... #

    @classmethod
    def of(cls, value: float, *, relative_accuracy: float) -> "Summary":
        sketch = DDSketch(relative_accuracy=relative_accuracy)
        sketch.observe(value)

        return cls(n=1, mean=value, max=value, sketch=sketch)

    # ....................... #

    def merge(self, other: "Summary") -> None:
        n = self.n + other.n
        self.mean += (other.mean - self.mean) * (other.n / n)
        self.n = n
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
        out[key] = [s.n, s.mean, s.max, zero, {str(b): c for b, c in bins.items()}]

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
            n, mean, top, zero, bins = item
            sketch = DDSketch.from_bins(
                zero,
                {int(b): c for b, c in bins.items()},
                relative_accuracy=relative_accuracy,
            )
            summary = Summary(n=n, mean=series_value(mean), max=series_value(top), sketch=sketch)

        except (TypeError, ValueError, AttributeError, OverflowError, CoreException):
            raise _undecodable(f"a rollup entry for {key!r} is malformed") from None

        if (
            isinstance(summary.n, bool)
            or not isinstance(summary.n, int)
            or summary.n <= 0
            or summary.n != sketch.count
        ):
            raise _undecodable(f"a rollup entry for {key!r} is inconsistent")

        out[str(key)] = summary

    return missing, out
