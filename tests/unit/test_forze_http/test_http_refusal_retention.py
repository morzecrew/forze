"""A skipped admission keeps a retained refusal until the service is actually admitted again."""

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
from forze_http.kernel.client import HttpClient

SERVICE = "http://a.example"
TARGET = "http_service:a"


def _transport(sent: list[str]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    return httpx.MockTransport(handler)


def _enforcing() -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True), production=True)


def _refused(client: HttpClient) -> list[tuple[object, ...]]:
    return list(client._HttpClient__refused)  # type: ignore[attr-defined]


@pytest.fixture(autouse=True)
def _proxy_env_free(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "SOCKS_PROXY",
        "socks_proxy",
        "NO_PROXY",
        "no_proxy",
    ):
        monkeypatch.delenv(name, raising=False)


async def _open_with_refused_service(sent: list[str]) -> HttpClient:
    client = HttpClient()
    await client.initialize()
    client.admit_service(SERVICE, target=TARGET)
    client._require_client()._transport = _transport(sent)

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            transport_guard=_enforcing(),
            transport_target="forze_http:start",
        )

    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details == {"target": TARGET, "rules": [PLAINTEXT]}
    assert [(each[:2], each[3]) for each in _refused(client)] == [((SERVICE, TARGET), False)]

    return client


async def test_probe_1_a_skipped_admission_keeps_the_retained_refusal() -> None:
    sent: list[str] = []
    client = await _open_with_refused_service(sent)
    replacement = TransportGuard(policy=TransportPolicy(ca_file="/etc/one-ca.pem"))

    try:
        await client.initialize(
            transport_guard=replacement,
            transport_target="forze_http:start",
        )
        client.admit_service(SERVICE, target=TARGET)

        assert [(each[:2], each[3]) for each in _refused(client)] == [((SERVICE, TARGET), False)]

        with pytest.raises(CoreException) as caught:
            await client.request("GET", "http://a.example/x")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": TARGET, "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()


async def test_probe_2_a_same_anchor_admission_clears_the_refusal() -> None:
    sent: list[str] = []
    client = await _open_with_refused_service(sent)

    try:
        client.admit_service(SERVICE, target=TARGET)

        assert _refused(client) == []
        response = await client.request("GET", "http://a.example/x")

        assert response.status_code == 200
        assert sent == ["http://a.example/x"]

    finally:
        await client.close()


async def test_probe_3_a_same_anchor_guard_swap_clears_the_refusal() -> None:
    sent: list[str] = []
    client = await _open_with_refused_service(sent)
    swapping = TransportGuard(policy=TransportPolicy())

    try:
        client.admit_service(SERVICE, target=TARGET, transport_guard=swapping)

        assert _refused(client) == []
        response = await client.request("GET", "http://a.example/x")

        assert response.status_code == 200
        assert sent == ["http://a.example/x"]

    finally:
        await client.close()
