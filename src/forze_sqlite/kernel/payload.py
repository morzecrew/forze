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

_UNORDERED: Final = frozenset({"s", "fs", "m"})
"""Tags whose members are listed in whatever order the value iterated in."""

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

_BODY: Final[dict[str, type[Any]]] = {
    "u": str,
    "dt": str,
    "d": str,
    "t": str,
    "td": list,
    "n": str,
    "b": str,
    "fs": list,
    "s": list,
    "tp": list,
    "o": dict,
    "m": list,
}
"""The JSON type of the value the encoder writes under each tag."""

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


def _written_shape(tag: Any, inner: Any) -> bool:
    """Whether *inner* is shaped as the encoder writes *tag*'s value: a string is never read
    as a tuple, nor a number as a Decimal."""

    if not isinstance(inner, _BODY[tag]):
        return False

    if tag == "td":
        return len(inner) == 3 and all(type(x) is int for x in inner)

    if tag == "m":
        return all(isinstance(p, list) and len(p) == 2 for p in inner)

    return True


# ....................... #


def _decode(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode(x) for x in value]  # pyright: ignore[reportUnknownVariableType]

    if isinstance(value, dict):
        if list(value) == [_TAG]:  # pyright: ignore[reportUnknownArgumentType]
            tag, inner = value[_TAG]

            if not _written_shape(tag, inner):
                raise TypeError(f"a {tag!r} tag holds a value of another shape")

            return _DECODE[tag](inner)

        return {k: _decode(x) for k, x in value.items()}  # pyright: ignore[reportUnknownVariableType]

    return value


# ....................... #


def _canonical(value: Any) -> Any:
    """Encoded *value* with the members of each set, and the pairs of each mapping with keys
    that are not strings, in one order."""

    if isinstance(value, list):
        return [_canonical(x) for x in value]  # pyright: ignore[reportUnknownVariableType]

    if isinstance(value, dict):
        if list(value) == [_TAG]:  # pyright: ignore[reportUnknownArgumentType]
            tag, inner = value[_TAG]

            # An escaped mapping is plain data: its own "$" key holds a value, not a tag.
            if tag == "o":
                return {_TAG: [tag, {k: _canonical(x) for k, x in inner.items()}]}

            if tag in _UNORDERED:
                members = [_canonical(x) for x in inner]

                return {_TAG: [tag, sorted(members, key=lambda x: json.dumps(x, sort_keys=True))]}

            return {_TAG: [tag, _canonical(inner)]}

        return {k: _canonical(x) for k, x in value.items()}  # pyright: ignore[reportUnknownVariableType]

    return value


# ....................... #


def encode_payload(mapping: Mapping[str, Any], *, sort_keys: bool = False) -> bytes:
    """*mapping* as compact JSON, each value tagged with its type where JSON has none.

    :param sort_keys: Write every mapping's keys, every set's members and the pairs of every
        mapping with keys that are not strings in order, so equal values give equal bytes:
        for comparing values, as a stored payload keeps the order it was given.
    """

    encoded = _canonical(_encode(mapping)) if sort_keys else _encode(mapping)

    return json.dumps(encoded, separators=(",", ":"), sort_keys=sort_keys).encode()


# ....................... #


def decode_payload(payload: bytes) -> JsonDict:
    """The mapping :func:`encode_payload` wrote.

    :raises ValueError: the payload is not one :func:`encode_payload` writes.
    """

    try:
        data = _decode(json.loads(payload))

    # An unknown tag, or a value not shaped as its tag's, fails the shape check; one of the
    # right shape can still fail its decoder: a "n" word is no Decimal, a "td" day count
    # overflows.
    except (
        KeyError,
        TypeError,
        IndexError,
        AttributeError,
        ArithmeticError,
        RecursionError,
    ) as error:
        raise ValueError(f"malformed tag: {error}") from None

    if not isinstance(data, dict):
        raise ValueError("not an object")

    return data  # pyright: ignore[reportUnknownVariableType]
