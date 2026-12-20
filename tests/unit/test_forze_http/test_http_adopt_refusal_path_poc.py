"""Proof that path tricks an admission check skips cannot bypass a refused service."""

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
from forze_http.kernel.client.client import HttpClient, _is_under_refusal


def test_an_unparseable_url_is_not_under_a_refusal() -> None:
    assert _is_under_refusal("http://[::1", "http://a.example") is False


@pytest.mark.parametrize("path", ["resource;v=1", "%25resource"])
async def test_a_refused_service_is_not_bypassed_by_an_unsafe_admission_path(
    path: str,
) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://a.example", target="http_service:a")
    client._require_client()._transport = httpx.MockTransport(handler)
    enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

    try:
        with pytest.raises(CoreException):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=enforcing,
            )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", f"http://a.example/{path}")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()


@pytest.mark.parametrize("path", ["svc;v=1/resource", "svc;v=1/%25resource"])
async def test_service_segment_parameters_do_not_bypass_a_refused_service(path: str) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://example.com/svc", target="http_service:a")
    client._require_client()._transport = httpx.MockTransport(handler)
    enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

    try:
        with pytest.raises(CoreException):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=enforcing,
            )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", f"http://example.com/{path}")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()
