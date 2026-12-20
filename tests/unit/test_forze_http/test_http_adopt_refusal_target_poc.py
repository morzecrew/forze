"""Proof that a refused guard adoption holds the leg actually refused, not just the new service."""

from __future__ import annotations

import httpx
import pytest

from forze.application.contracts.transport import (
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_http.kernel.client.client import HttpClient


def _enforcing() -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True), production=True)


async def _client_with_refused_service() -> tuple[HttpClient, list[str]]:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://a.example", target="http_service:a")
    client._require_client()._transport = httpx.MockTransport(handler)

    return client, sent


async def test_admit_service_records_the_open_leg_the_enforcing_guard_refused() -> None:
    client, sent = await _client_with_refused_service()

    try:
        with pytest.raises(CoreException) as refused:
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=_enforcing(),
            )

        assert refused.value.code == TRANSPORT_REFUSED
        assert refused.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}

        with pytest.raises(CoreException) as caught:
            await client.request("GET", "http://a.example/x")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()


async def test_open_client_initialize_records_the_open_leg_the_enforcing_guard_refused() -> None:
    client, sent = await _client_with_refused_service()

    try:
        with pytest.raises(CoreException) as refused:
            await client.initialize(
                transport_guard=_enforcing(),
                transport_target="forze_http:h",
            )

        assert refused.value.code == TRANSPORT_REFUSED
        assert refused.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}

        with pytest.raises(CoreException) as caught:
            await client.request("GET", "http://a.example/x")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()
