"""Branch coverage for refused guard adoption in HttpClient."""

from __future__ import annotations

import ssl
from typing import Any

import httpx
import pytest

from forze.application.contracts.transport import (
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import (
    kex as kex_module,
)
from forze.application.contracts.transport import (
    policy as policy_module,
)
from forze.base.exceptions import CoreException
from forze_http.kernel.client.client import HttpClient


class _BoomEvidence:
    def strict_groups(self, target: str) -> tuple[str, ...] | None:
        return None

    def admitted(self, *args: Any, **kwargs: Any) -> bool:
        raise RuntimeError("boom")

    def forget(self, owner: Any) -> None:
        return None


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
    ):
        monkeypatch.delenv(name, raising=False)


def _fake_hold(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(policy_module, "openssl_groups", lambda suites: ":".join(suites))

    def hold(context: ssl.SSLContext, suites: Any) -> None:
        kex_module._HELD[context] = tuple(suites)
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.options |= ssl.OP_NO_TICKET

    monkeypatch.setattr(policy_module, "hold", hold)


async def test_a_non_refusal_adopt_failure_records_no_refusal() -> None:
    client = HttpClient()
    await client.initialize()
    client.admit_service("https://a.example", target="http_service:a")
    boom = TransportGuard(
        policy=TransportPolicy(enforce=True), production=True, evidence=_BoomEvidence()
    )

    try:
        with pytest.raises(RuntimeError, match="boom"):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=boom,
            )

    finally:
        await client.close()


async def test_a_repeated_refused_adoption_keeps_one_refusal() -> None:
    enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
    client = HttpClient()
    await client.initialize()
    client.admit_service("http://a.example", target="http_service:a")

    try:
        for _ in range(2):
            with pytest.raises(CoreException) as caught:
                client.admit_service(
                    "http://b.example",
                    target="http_service:b",
                    transport_guard=enforcing,
                )

            assert caught.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}

    finally:
        await client.close()


async def test_a_proxy_change_rejects_a_new_held_lane_and_rolls_it_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    client = HttpClient()
    await client.initialize()
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    guard = TransportGuard(
        policy=TransportPolicy(enforce=True, _kex_groups=("x25519mlkem768",)),
        production=True,
        exempt=frozenset({"http_service:b"}),
    )

    try:
        with pytest.raises(CoreException) as caught:
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=guard,
            )

        assert caught.value.kind == "configuration"
        assert client._HttpClient__held == {}
        assert client._HttpClient__services == []

    finally:
        await client.close()


async def test_a_proxy_change_restores_an_existing_held_lane_and_service(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    policy = TransportPolicy(enforce=True, _kex_groups=("x25519mlkem768",))
    context = ssl.create_default_context()
    kex_module._HELD[context] = ("x25519mlkem768",)
    client = HttpClient()
    await client.initialize()
    client.admit_service("https://d.example", target="http_service:d")
    client._HttpClient__held["http_service:d"] = (
        ("x25519mlkem768",),
        context,
        policy,
    )
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    guard = TransportGuard(policy=policy, production=True, exempt=frozenset({"http_service:d"}))

    try:
        with pytest.raises(CoreException) as caught:
            client.admit_service(
                "https://d.example",
                target="http_service:d",
                transport_guard=guard,
            )

        assert caught.value.kind == "configuration"
        assert client._HttpClient__held["http_service:d"][1] is context
        assert ("https://d.example", "http_service:d") in client._HttpClient__services

    finally:
        await client.close()


async def test_a_refused_adoption_restores_an_existing_held_lane_and_service(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    policy = TransportPolicy(enforce=True, _kex_groups=("x25519mlkem768",))
    context = ssl.create_default_context()
    kex_module._HELD[context] = ("x25519mlkem768",)
    client = HttpClient()
    await client.initialize("http://api.example")
    client.admit_service("https://d.example", target="http_service:d")
    client._HttpClient__held["http_service:d"] = (
        ("x25519mlkem768",),
        context,
        policy,
    )
    enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

    try:
        with pytest.raises(CoreException) as caught:
            client.admit_service(
                "https://d.example",
                target="http_service:d",
                transport_guard=enforcing,
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {
            "target": "forze_http:HttpClient",
            "rules": [PLAINTEXT],
        }
        assert client._HttpClient__held["http_service:d"][1] is context
        assert ("https://d.example", "http_service:d") in client._HttpClient__services

    finally:
        await client.close()


async def test_a_successful_service_admission_with_a_held_lane_opens_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    guard = TransportGuard(
        policy=TransportPolicy(enforce=True, _kex_groups=("x25519mlkem768",)),
        production=True,
        exempt=frozenset({"http_service:c"}),
    )
    client = HttpClient()
    await client.initialize()
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        client.admit_service(
            "https://c.example",
            target="http_service:c",
            transport_guard=guard,
        )
        client._HttpClient__lanes[0][2]._transport = httpx.MockTransport(handler)
        response = await client.request("GET", "https://c.example/x")

        assert response.status_code == 200
        assert sent == ["https://c.example/x"]
        assert len(client._HttpClient__lanes) == 1

    finally:
        await client.close()
