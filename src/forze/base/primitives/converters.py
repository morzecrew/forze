"""Typed attrs converters for string collection fields.

The mypy attrs plugin types an ``__init__`` parameter from its converter's signature, and never
solves a type variable there: a bare ``converter=frozenset`` or ``converter=tuple``, or a generic
converter, leaves ``Iterable[T]`` that refuses every argument. A converter with a concrete
element type is the one form it reads.

attrs copies a converter's parameter annotation into the generated ``__init__``, where
``typing.get_type_hints`` resolves it against the module of the class using it. This module
therefore keeps its annotations evaluated, with no ``from __future__ import annotations``: a
postponed ``"Iterable[str]"`` fails to resolve in any module that does not import ``Iterable``.
"""

from collections.abc import Iterable

# ----------------------- #


def str_frozenset(value: Iterable[str]) -> frozenset[str]:
    """Freeze *value* to a frozenset.

    :param value: The strings to freeze.
    :returns: The strings as a frozenset.
    """

    return frozenset(value)


def str_tuple(value: Iterable[str]) -> tuple[str, ...]:
    """Freeze *value* to a tuple, keeping its order.

    :param value: The strings to freeze.
    :returns: The strings as a tuple.
    """

    return tuple(value)
