"""Cursor token helpers for mock pagination.

Two families live here:

- ``_mock_keyset_*``: keyset (seek) pagination, re-imported from
  ``forze.application.contracts.querying.internal.ordering``, which the SQLite
  document store pages with too.  Used by the mock document adapter.
- ``_mock_cursor_*``: legacy offset-index tokens still used by the mock
  analytics and search adapters.
"""

from __future__ import annotations

import base64
from typing import (
    Any,
    cast,
)

import orjson

from forze.application.contracts.querying import (
    CursorPaginationExpression,
    resolved_cursor_limit,
)
from forze.application.contracts.querying.internal.ordering import (
    keyset_parse as _mock_keyset_parse,
)
from forze.application.contracts.querying.internal.ordering import (
    keyset_sort_rows as _mock_keyset_sort_docs,
)
from forze.application.contracts.querying.internal.ordering import (
    keyset_window as _mock_keyset_window,
)
from forze.base.exceptions import exc


def _b64url_json_dumps(payload: dict[str, int]) -> str:
    raw = orjson.dumps(payload, option=orjson.OPT_SORT_KEYS)
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _b64url_json_loads_dict(token: str) -> dict[str, int]:
    pad = "=" * (-len(token) % 4)
    raw = base64.urlsafe_b64decode(token + pad)
    data_any: Any = orjson.loads(raw)

    if not isinstance(data_any, dict) or "s" not in data_any:
        raise ValueError

    start = int(cast(Any, data_any["s"]))

    # Not an offset the mock mints: past 63 bits the next page's token could not be encoded.
    if not 0 <= start < 2**63:
        raise ValueError

    return {"s": start}


def _mock_cursor_start_and_limit(  # pyright: ignore[reportPrivateUsage, reportUnusedFunction]
    cursor: CursorPaginationExpression | None,
) -> tuple[int, int]:
    c = dict(cursor or {})

    if c.get("after") and c.get("before"):
        raise exc.validation("Cursor pagination: pass at most one of 'after' or 'before'")

    # Shared coerce + positive-check + clamp to [1, MAX_CURSOR_LIMIT] (a non-int is a 400,
    # a huge value is bounded), keeping the mock's paging identical to the real backends.
    lim = resolved_cursor_limit(c)

    start = 0

    if c.get("after"):
        try:
            payload = _b64url_json_loads_dict(str(c["after"]))

        except (ValueError, KeyError, TypeError) as e:
            raise exc.validation("Invalid cursor token") from e

        start = int(payload["s"])

    elif c.get("before"):
        try:
            payload = _b64url_json_loads_dict(str(c["before"]))

        except (ValueError, KeyError, TypeError) as e:
            raise exc.validation("Invalid cursor token") from e

        page_start = int(payload["s"])
        start = max(0, page_start - lim)

    return start, int(lim)


def _mock_cursor_tokens(  # pyright: ignore[reportPrivateUsage, reportUnusedFunction]
    start: int,
    page_len: int,
    *,
    has_more: bool,
) -> tuple[str | None, str | None]:
    next_c: str | None = None
    prev_c: str | None = None

    if has_more:
        next_c = _b64url_json_dumps({"s": start + page_len})

    if start > 0:
        prev_c = _b64url_json_dumps({"s": start})

    return next_c, prev_c


__all__ = [
    "_mock_cursor_start_and_limit",
    "_mock_cursor_tokens",
    "_mock_keyset_parse",
    "_mock_keyset_sort_docs",
    "_mock_keyset_window",
]
