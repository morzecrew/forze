"""Typed attrs converters for string collection fields.

A bare ``converter=frozenset`` or ``converter=tuple`` leaves the generated ``__init__``
parameter typed ``Iterable[_T_co]`` for the mypy attrs plugin, with the type variable never
solved, so mypy refuses any argument to it, including through ``app.add_middleware``.
"""

from collections.abc import Iterable

# ----------------------- #


def str_frozenset(value: Iterable[str]) -> frozenset[str]:
    """Freeze *value* to a frozenset.

    :param value: The strings to freeze.
    :returns: The strings as a frozenset.
    """

    return frozenset(value)


# ....................... #


def str_tuple(value: Iterable[str]) -> tuple[str, ...]:
    """Freeze *value* to a tuple, keeping its order.

    :param value: The strings to freeze.
    :returns: The strings as a tuple.
    """

    return tuple(value)
