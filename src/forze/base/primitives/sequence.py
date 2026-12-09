from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import Self
from uuid import UUID

import attrs

from forze.base.descriptors import hybridmethod

# ----------------------- #
# Typed attrs converters
#
# The mypy attrs plugin types an ``__init__`` parameter from its converter's signature, and
# never solves a type variable there: a bare ``converter=frozenset`` or ``converter=tuple``,
# or a generic converter, leaves ``Iterable[T]`` that refuses every argument. A converter
# with a concrete element type is the one form it reads.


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


def int_tuple(value: Iterable[int]) -> tuple[int, ...]:
    """Freeze *value* to a tuple, keeping its order.

    :param value: The integers to freeze.
    :returns: The integers as a tuple.
    """

    return tuple(value)


def bytes_tuple(value: Iterable[bytes]) -> tuple[bytes, ...]:
    """Freeze *value* to a tuple, keeping its order.

    :param value: The byte strings to freeze.
    :returns: The byte strings as a tuple.
    """

    return tuple(value)


def uuid_tuple(value: Iterable[UUID]) -> tuple[UUID, ...]:
    """Freeze *value* to a tuple, keeping its order.

    :param value: The UUIDs to freeze.
    :returns: The UUIDs as a tuple.
    """

    return tuple(value)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AbstractSequence[X]:
    """Typed sequence of items with merging capabilities."""

    items: tuple[X, ...] = attrs.field(factory=tuple)
    """Items for this sequence."""

    # ....................... #

    def add(self, *items: X) -> Self:
        """Add items to this sequence."""

        return attrs.evolve(self, items=(*self.items, *items))

    # ....................... #

    @hybridmethod
    def merge[V](
        cls: type[AbstractSequence[V]],  # type: ignore[misc, override]
        *sequences: AbstractSequence[V],
    ) -> AbstractSequence[V]:
        """Merge multiple sequences into a single sequence."""

        merged_items: tuple[V, ...] = ()

        for sequence in sequences:
            merged_items = (*merged_items, *sequence.items)

        res = cls(items=merged_items)

        return res

    # ....................... #

    @merge.instancemethod  # type: ignore[arg-type]
    def _merge_instance(  # type: ignore[misc, override]
        self: AbstractSequence[X],
        *sequences: AbstractSequence[X],
    ) -> AbstractSequence[X]:
        return type(self).merge(self, *sequences)

    # ....................... #

    def __iter__(self) -> Iterator[X]:
        return iter(self.items)
