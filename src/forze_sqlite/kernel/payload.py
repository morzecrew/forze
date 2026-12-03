"""A stored mapping as compact JSON that keeps each value's type.

The mapping a document codec persists holds UUIDs, datetimes, Decimals and other values plain
JSON turns into strings; the in-process filter compares them as what they are, and sorts them
the way a column would. Each such value is written as a one-key object ``{"$": [tag, value]}``,
and an object whose only key is ``"$"`` is always such a tag, so a stored mapping that holds
that key itself is written under the ``"o"`` tag. An enum member is written as its value, which
is what a column holds and what the filter compares it by.
"""

import base64
import json
from collections.abc import Callable, Mapping
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any, Final
from uuid import UUID

from pydantic_core import to_jsonable_python

from forze.base.primitives import JsonDict

# ----------------------- #

_TAG: Final = "$"

# Checked in order: a datetime is a date, and an enum may also be a str or an int.
_ENCODE: Final[tuple[tuple[type[Any], str, Callable[[Any], Any]], ...]] = (
    (UUID, "u", str),
    (datetime, "dt", datetime.isoformat),
    (date, "d", date.isoformat),
    (time, "t", time.isoformat),
    (timedelta, "td", lambda v: [v.days, v.seconds, v.microseconds]),
    (Decimal, "n", str),
    (bytes, "b", lambda v: base64.b64encode(v).decode()),
    (frozenset, "fs", lambda v: [_encode(x) for x in v]),
    (set, "s", lambda v: [_encode(x) for x in v]),
    (tuple, "tp", lambda v: [_encode(x) for x in v]),
)

_DECODE: Final[dict[str, Callable[[Any], Any]]] = {
    "u": UUID,
    "dt": datetime.fromisoformat,
    "d": date.fromisoformat,
    "t": time.fromisoformat,
    "td": lambda v: timedelta(days=v[0], seconds=v[1], microseconds=v[2]),
    "n": Decimal,
    "b": base64.b64decode,
    "fs": lambda v: frozenset(_decode(x) for x in v),
    "s": lambda v: {_decode(x) for x in v},
    "tp": lambda v: tuple(_decode(x) for x in v),
    "o": lambda v: {k: _decode(x) for k, x in v.items()},
    "m": lambda v: {_decode(k): _decode(x) for k, x in v},
}

# ....................... #


def _encode(value: Any) -> Any:
    if isinstance(value, Enum):
        return _encode(value.value)

    if value is None or isinstance(value, (bool, int, float, str)):
        return value

    if isinstance(value, Mapping):
        items: Mapping[Any, Any] = value

        if not all(isinstance(k, str) for k in items):
            return {_TAG: ["m", [[_encode(k), _encode(x)] for k, x in items.items()]]}

        out = {k: _encode(x) for k, x in items.items()}

        return {_TAG: ["o", out]} if list(out) == [_TAG] else out

    if isinstance(value, list):
        return [_encode(x) for x in value]  # pyright: ignore[reportUnknownVariableType]

    for kind, tag, encode in _ENCODE:
        if isinstance(value, kind):
            return {_TAG: [tag, encode(value)]}

    # A type JSON has no tag for (a URL, an IP address): its JSON form, which the model's
    # codec reads back when it decodes the row.
    return _encode(to_jsonable_python(value))


# ....................... #


def _decode(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode(x) for x in value]  # pyright: ignore[reportUnknownVariableType]

    if isinstance(value, dict):
        if list(value) == [_TAG]:  # pyright: ignore[reportUnknownArgumentType]
            tag, inner = value[_TAG]

            return _DECODE[tag](inner)

        return {k: _decode(x) for k, x in value.items()}  # pyright: ignore[reportUnknownVariableType]

    return value


# ....................... #


def encode_payload(mapping: Mapping[str, Any], *, sort_keys: bool = False) -> bytes:
    """*mapping* as compact JSON, each value tagged with its type where JSON has none.

    :param sort_keys: Write every mapping's keys in order, so equal mappings give equal bytes.
    """

    return json.dumps(_encode(mapping), separators=(",", ":"), sort_keys=sort_keys).encode()


# ....................... #


def decode_payload(payload: bytes) -> JsonDict:
    """The mapping :func:`encode_payload` wrote.

    :raises ValueError: the payload is not one :func:`encode_payload` writes.
    """

    try:
        data = _decode(json.loads(payload))

    except (KeyError, TypeError, IndexError) as error:
        raise ValueError(f"malformed tag: {error}") from None

    if not isinstance(data, dict):
        raise ValueError("not an object")

    return data  # pyright: ignore[reportUnknownVariableType]
