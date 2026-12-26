"""The inference client's destination map stops at MAX_ORIGINS distinct origins."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from forze.application.contracts.transport import TransportGuard, TransportPolicy
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze_inference.http import InferenceHttpClient


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ):
        monkeypatch.delenv(name, raising=False)


class _LegRecorder:
    """An evidence double that records every leg admitted."""

    def __init__(self) -> None:
        self.legs: list[Any] = []

    def strict_groups(self, target: str) -> tuple[str, ...] | None:
        return None

    def admitted(
        self,
        leg: Any,
        transport: Any,
        *,
        tenant: Any = None,
        owner: Any = None,
        context: Any = None,
        refusing: bool = False,
        alternative: bool = False,
    ) -> bool:
        self.legs.append(leg)
        return True

    def forget(self, owner: Any) -> None:
        pass

    def forget_admitted(self, owner: Any) -> None:
        pass


async def test_destinations_stop_at_the_origin_cap() -> None:
    recorder = _LegRecorder()
    guard = TransportGuard(policy=TransportPolicy(), evidence=recorder)  # type: ignore[arg-type]
    client = InferenceHttpClient()
    await client.initialize(
        "https://base.example",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
        transport_guard=guard,
    )

    try:
        for index in range(MAX_ORIGINS + 1):
            await client.post_json(f"https://h{index}.example/v1/score", {"x": 1})

        # The client's own leg, then every request was judged, past the cap too.
        assert len(recorder.legs) == 1 + MAX_ORIGINS + 1
        assert recorder.legs[-1].host == f"h{MAX_ORIGINS}.example"
        destinations = client._InferenceHttpClient__destinations  # type: ignore[attr-defined]
        assert list(destinations) == [
            ("https", f"h{index}.example", None) for index in range(MAX_ORIGINS)
        ]

    finally:
        await client.close()


async def test_an_existing_destination_refreshes_its_url() -> None:
    recorder = _LegRecorder()
    guard = TransportGuard(policy=TransportPolicy(), evidence=recorder)  # type: ignore[arg-type]
    client = InferenceHttpClient()
    await client.initialize(
        "https://base.example",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
        transport_guard=guard,
    )

    try:
        await client.post_json("https://h0.example/v1/score", {"x": 1})
        await client.post_json("https://h0.example/v2/score", {"x": 2})

        assert len(recorder.legs) == 1 + 2
        destinations = client._InferenceHttpClient__destinations  # type: ignore[attr-defined]
        assert destinations == {("https", "h0.example", None): "https://h0.example/v2/score"}

    finally:
        await client.close()
