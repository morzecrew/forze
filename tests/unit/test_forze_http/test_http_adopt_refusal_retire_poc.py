"""Proof that superseded or never-judged refusals do not keep a corrected client blocked."""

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


async def test_a_corrected_base_target_is_not_blocked_by_the_old_refusal() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    corrected = TransportGuard(
        policy=TransportPolicy(enforce=True),
        production=True,
        exempt=frozenset({"forze_http:new"}),
    )
    client = HttpClient()
    await client.initialize("http://api.example", transport_guard=TransportGuard())
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        with pytest.raises(CoreException) as refused:
            await client.initialize(
                "http://api.example",
                transport_guard=_enforcing(),
                transport_target="forze_http:old",
            )

        assert refused.value.details == {"target": "forze_http:old", "rules": [PLAINTEXT]}

        await client.initialize(
            "http://api.example",
            transport_guard=corrected,
            transport_target="forze_http:new",
        )

        response = await client.request("GET", "/x")

        assert response.status_code == 200
        assert sent == ["http://api.example/x"]

    finally:
        await client.close()


async def test_a_refused_unjudged_candidate_service_is_not_left_blocked() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://a.example", target="http_service:a")
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        with pytest.raises(CoreException) as refused:
            client.admit_service(
                "http://b.example",
                target="http_service:b",
                transport_guard=_enforcing(),
            )

        assert refused.value.code == TRANSPORT_REFUSED
        assert refused.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}

        # B was never judged and was removed from the declarations; a corrected report-only
        # initialize must not inherit its stale refusal.
        await client.initialize(
            transport_guard=TransportGuard(),
            transport_target="forze_http:new",
        )
        response = await client.request("GET", "http://b.example/x")

        assert response.status_code == 200
        assert sent == ["http://b.example/x"]

    finally:
        await client.close()
