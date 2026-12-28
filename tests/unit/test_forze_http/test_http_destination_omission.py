"""Dropped destinations are counted and overflow logged once per target or adoption."""

from __future__ import annotations

from unittest.mock import MagicMock

import httpx
import pytest

from forze.application.contracts.transport import TransportGuard, TransportPolicy
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze_http.kernel.client import HttpClient
from forze_http.kernel.client import client as client_module


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(client_module, "logger", logger)

    return logger


async def test_record_cap_counts_every_drop_and_warns_once(spy: MagicMock) -> None:
    client = HttpClient()
    await client.initialize(
        "https://base.example",
        transport=httpx.MockTransport(lambda request: httpx.Response(200)),
        transport_guard=TransportGuard(policy=TransportPolicy()),
        transport_target="forze_http:h",
    )

    try:
        for index in range(MAX_ORIGINS + 2):
            await client.request("GET", f"https://h{index}.example/x")

        assert client._HttpClient__destinations_omitted == 2  # type: ignore[attr-defined]
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        assert [entry[0] for entry in destinations] == [
            f"https://h{index}.example" for index in range(MAX_ORIGINS)
        ]

        spy.warning.assert_called_once()
        kwargs = spy.warning.call_args.kwargs
        assert kwargs["target"] == "forze_http:h"
        assert kwargs["count"] == 1

    finally:
        await client.close()


async def test_adoption_remap_counts_drops_and_warns_once(spy: MagicMock) -> None:
    client = HttpClient()
    await client.initialize(
        transport_guard=TransportGuard(),
        transport_target="forze_http:t1",
    )

    try:
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        context = client._HttpClient__verify  # type: ignore[attr-defined]
        existing = [f"https://s{index}.example" for index in range(MAX_ORIGINS - 2)]
        destinations.extend((origin, "http_service:s", context) for origin in existing)
        destinations.extend(
            [
                (existing[0], "forze_http:t1", context),  # duplicate after remap
                ("https://new-one.example", "forze_http:t1", context),
                ("https://new-two.example", "forze_http:t1", context),
                ("https://overflow.example", "forze_http:t1", context),  # over cap
            ]
        )

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:s",
        )

        assert client._HttpClient__destinations_omitted == 2  # type: ignore[attr-defined]
        spy.warning.assert_called_once()
        kwargs = spy.warning.call_args.kwargs
        assert kwargs["target"] == "http_service:s"
        assert kwargs["count"] == 2

    finally:
        await client.close()


async def test_adoption_without_drops_does_not_warn(spy: MagicMock) -> None:
    client = HttpClient()
    await client.initialize(
        transport_guard=TransportGuard(),
        transport_target="forze_http:t1",
    )

    try:
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        context = client._HttpClient__verify  # type: ignore[attr-defined]
        destinations.append(("https://a.example", "forze_http:t1", context))

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:s",
        )

        assert client._HttpClient__destinations_omitted == 0  # type: ignore[attr-defined]
        spy.warning.assert_not_called()

    finally:
        await client.close()
