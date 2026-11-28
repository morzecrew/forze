"""The port's default ``append_many``: one ``append`` per item, failing as those calls would.

# covers: forze.application.contracts.stream.ports.StreamCommandPort.append_many
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import final

import attrs
import pytest

from forze.application.contracts.stream import StreamAppend, StreamCommandPort

# ----------------------- #

pytestmark = pytest.mark.asyncio


@final
@attrs.define(slots=True, kw_only=True)
class _Recording(StreamCommandPort[str]):
    """Records each append; refuses the payload named in *refuse*."""

    refuse: str | None = None
    calls: list[tuple[str, str, str | None, str | None, datetime | None, dict[str, str]]] = (
        attrs.field(factory=list)
    )

    async def append(
        self,
        stream: str,
        payload: str,
        *,
        type: str | None = None,
        key: str | None = None,
        timestamp: datetime | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> str:
        if payload == self.refuse:
            raise RuntimeError(f"refused {payload}")

        self.calls.append((stream, payload, type, key, timestamp, dict(headers or {})))

        return f"{stream}-{len(self.calls)}"


# ....................... #


async def test_each_item_is_appended_with_its_own_arguments_in_order() -> None:
    port = _Recording()
    at = datetime(2026, 1, 1, tzinfo=UTC)

    ids = await port.append_many(
        [
            StreamAppend(stream="a", payload="1", type="t", key="k", timestamp=at),
            StreamAppend(stream="b", payload="2", headers={"trace": "x"}),
        ]
    )

    assert ids == ["a-1", "b-2"]
    assert port.calls == [
        ("a", "1", "t", "k", at, {}),
        ("b", "2", None, None, None, {"trace": "x"}),
    ]


async def test_a_failure_keeps_the_items_before_it_and_attempts_none_after() -> None:
    port = _Recording(refuse="2")

    with pytest.raises(RuntimeError, match="refused 2"):
        await port.append_many([StreamAppend(stream="a", payload=p) for p in ("1", "2", "3")])

    assert [call[1] for call in port.calls] == ["1"]
