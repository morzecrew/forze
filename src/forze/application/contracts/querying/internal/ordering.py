"""In-process sort and keyset paging over plain row mappings.

The ordering half of :mod:`.matching`: a store that filters rows in process (the in-memory mock,
the SQLite document store) sorts and pages them here, so every such store orders, seeks and
mints cursors exactly as the others do. The comparisons are the shared ones the real gateways'
keyset tokens use (:func:`ordered_compare`), so an offset page and a cursor page agree, and a
missing field sorts like a null.

Imported by its module path, not from the package: the cursor machinery it builds on imports
this package first.
"""

from collections.abc import Sequence
from functools import cmp_to_key
from typing import Any

from forze.base.exceptions import exc
from forze.base.primitives import JsonDict
from forze.base.primitives.projection import MISSING, path_get

from ..expressions import CursorPaginationExpression, QuerySortExpression
from ..pagination import (
    CursorBinding,
    keyset_page_bounds,
    ordered_compare,
    resolve_sort_keys,
    resolved_cursor_limit,
    row_passes_keyset_seek,
    row_value_for_sort_key,
    validate_cursor_token,
)

# ----------------------- #


def sort_rows(rows: list[JsonDict], sorts: QuerySortExpression | None) -> list[JsonDict]:
    """*rows* in the order *sorts* gives them: each key in its own direction, a null (or a
    missing field) the smallest value unless the key sets ``nulls``; *rows* itself without a
    sort."""

    keys = resolve_sort_keys(sorts)

    if not keys:
        return rows

    def _val(row: JsonDict, field: str) -> Any:
        value = path_get(row, field)
        return None if value is MISSING else value

    # Each key's value read once per row, not on every comparison the sort makes.
    decorated = [([_val(row, field) for field, _, _ in keys], row) for row in rows]

    def _cmp(a: tuple[list[Any], JsonDict], b: tuple[list[Any], JsonDict]) -> int:
        for index, (_field, direction, nulls) in enumerate(keys):
            c = ordered_compare(a[0][index], b[0][index], direction=direction, nulls=nulls)

            if c:
                return c

        return 0

    decorated.sort(key=cmp_to_key(_cmp))

    return [row for _values, row in decorated]


# ....................... #


def keyset_parse(cursor: CursorPaginationExpression | None) -> tuple[int, bool, bool]:
    """``(limit, after, before)`` of a cursor: the limit coerced and clamped as every backend
    clamps it.

    :raises CoreException: ``validation`` when both ``after`` and ``before`` are given.
    """

    c = dict(cursor or {})

    if c.get("after") and c.get("before"):
        raise exc.validation("Cursor pagination: pass at most one of 'after' or 'before'")

    return resolved_cursor_limit(c), c.get("after") is not None, c.get("before") is not None


# ....................... #


def keyset_sort_rows(
    rows: list[JsonDict],
    *,
    sort_keys: Sequence[str],
    directions: Sequence[str],
    nulls: Sequence[str],
) -> list[JsonDict]:
    """*rows* in the keyset's total order, by the comparison a seek applies to a token's values,
    so page boundaries fall where the token says."""

    def _cmp(a: JsonDict, b: JsonDict) -> int:
        for key, direction, null_order in zip(sort_keys, directions, nulls, strict=True):
            c = ordered_compare(
                row_value_for_sort_key(a, key),
                row_value_for_sort_key(b, key),
                direction=direction,
                nulls=null_order,
            )

            if c:
                return c

        return 0

    return sorted(rows, key=cmp_to_key(_cmp))


# ....................... #


def keyset_fetch(
    rows: list[JsonDict],
    *,
    cursor: CursorPaginationExpression | None,
    sort_keys: Sequence[str],
    directions: Sequence[str],
    nulls: Sequence[str],
    binding: CursorBinding | None = None,
) -> list[JsonDict]:
    """The rows a keyset page fetches: sorted, past the cursor's sort values, at most one more
    than the limit, in fetch order (nearest the cursor first, so reversed for ``before``).

    What a gateway's ``LIMIT n + 1`` statement returns before it re-reverses a ``before`` page;
    :func:`keyset_page_bounds` turns it into the page and its tokens.

    :raises CoreException: ``validation`` for a token that does not fit the sort.
    """

    lim, use_after, use_before = keyset_parse(cursor)
    ordered = keyset_sort_rows(rows, sort_keys=sort_keys, directions=directions, nulls=nulls)

    if use_after or use_before:
        token = str(dict(cursor or {})["after" if use_after else "before"])
        values = validate_cursor_token(
            token,
            sort_keys=sort_keys,
            directions=directions,
            nulls=nulls,
            binding=binding,
        )
        # Rows are filtered by the seek, never sliced by index, as the gateways' WHERE does.
        ordered = [
            row
            for row in ordered
            if row_passes_keyset_seek(
                row,
                sort_keys=sort_keys,
                directions=directions,
                nulls=nulls,
                cursor_values=values,
                after=use_after,
            )
        ]

    if use_before:
        ordered.reverse()

    return ordered[: lim + 1]


# ....................... #


def keyset_window(
    rows: list[JsonDict],
    *,
    cursor: CursorPaginationExpression | None,
    sort_keys: Sequence[str],
    directions: Sequence[str],
    nulls: Sequence[str],
    binding: CursorBinding | None = None,
) -> tuple[list[JsonDict], bool, str | None, str | None]:
    """One keyset page of *rows*: ``(page, has_more, next_cursor, prev_cursor)``.

    *binding* (spec, tenant, filter) is checked against the incoming token and embedded in the
    minted ones when cursor signing is on.
    """

    lim, use_after, use_before = keyset_parse(cursor)

    return keyset_page_bounds(
        keyset_fetch(
            rows,
            cursor=cursor,
            sort_keys=sort_keys,
            directions=directions,
            nulls=nulls,
            binding=binding,
        ),
        lim,
        sort_keys=sort_keys,
        directions=directions,
        nulls=nulls,
        binding=binding,
        use_after=use_after,
        use_before=use_before,
    )
