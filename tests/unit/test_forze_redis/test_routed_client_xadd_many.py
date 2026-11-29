"""Routed-client delegation for the batched stream append.

# covers: RoutedRedisClient.xadd_many
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("redis")

from forze_redis.kernel.client.routed_client import RoutedRedisClient

# ----------------------- #


class _Inner:
    def __init__(self) -> None:
        self.calls: list[tuple[list[tuple[str, dict[str, Any]]], int | None, bool]] = []

    async def xadd_many(
        self,
        entries: Sequence[tuple[str, dict[str, Any]]],
        *,
        maxlen: int | None = None,
        approx: bool = True,
    ) -> list[str]:
        self.calls.append((list(entries), maxlen, approx))
        return [f"{i}-0" for i in range(len(entries))]


async def test_xadd_many_delegates_to_the_tenant_client(monkeypatch: pytest.MonkeyPatch) -> None:
    inner = _Inner()

    async def _get_client(self: Any) -> Any:
        return inner

    monkeypatch.setattr(RoutedRedisClient, "_get_client", _get_client)

    routed = RoutedRedisClient(
        secrets=None,  # type: ignore[arg-type]  # unused — _get_client is stubbed
        secret_ref_for_tenant={},
        tenant_provider=lambda: UUID(int=1),
    )

    ids = await routed.xadd_many([("a", {"n": "1"}), ("b", {"n": "2"})], maxlen=50, approx=False)

    assert ids == ["0-0", "1-0"]
    assert inner.calls == [([("a", {"n": "1"}), ("b", {"n": "2"})], 50, False)]
