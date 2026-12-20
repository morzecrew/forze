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


async def test_a_rolled_back_candidate_service_keeps_its_refusal_until_readmitted() -> None:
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

        # B was rolled back; an unrelated successful initialize supersedes only the legs it
        # admits, so B stays refused until it is admitted again.
        await client.initialize(
            transport_guard=TransportGuard(),
            transport_target="forze_http:new",
        )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", "http://b.example/x")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:b", "rules": [PLAINTEXT]}
        assert sent == []

        client.admit_service("http://b.example", target="http_service:b")
        response = await client.request("GET", "http://b.example/x")

        assert response.status_code == 200
        assert sent == ["http://b.example/x"]

    finally:
        await client.close()


async def test_a_rolled_back_service_refusal_survives_an_unrelated_initialize() -> None:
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

        assert refused.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}

        # Unrelated successful initialize: A is admitted again and supersedes its refusal,
        # while rolled-back B keeps its refusal until B is admitted again.
        await client.initialize(
            transport_guard=TransportGuard(),
            transport_target="forze_http:new",
        )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", "http://b.example/x")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:b", "rules": [PLAINTEXT]}
        assert sent == []

        client.admit_service("http://b.example", target="http_service:b")
        response = await client.request("GET", "http://b.example/x")

        assert response.status_code == 200
        assert sent == ["http://b.example/x"]

    finally:
        await client.close()
