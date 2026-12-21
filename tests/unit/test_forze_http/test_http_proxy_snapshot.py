"""The open-time proxy-environment snapshot refuses a late held service lane on any change."""

from __future__ import annotations

import ssl
from typing import Any

import pytest

from forze.application.contracts.transport import (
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


def _proxy_env_free(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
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


def _held_guard(exempt: str) -> TransportGuard:
    return TransportGuard(
        policy=TransportPolicy(enforce=True, _kex_groups=("x25519mlkem768",)),
        production=True,
        exempt=frozenset({exempt}),
    )


async def test_same_scheme_proxy_endpoint_swap_refuses_new_held_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://a.example:3128")
    client = HttpClient()
    await client.initialize()
    assert client.routes_through_env_proxy
    monkeypatch.setenv("HTTP_PROXY", "http://b.example:3128")

    try:
        with pytest.raises(CoreException) as caught:
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=_held_guard("http_service:b"),
            )

        assert caught.value.kind == "configuration"
        assert client._HttpClient__held == {}
        assert client._HttpClient__services == []

    finally:
        await client.close()


async def test_a_proxy_endpoint_swap_restores_an_existing_held_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://a.example:3128")
    client = HttpClient()
    await client.initialize()
    client.admit_service("https://d.example", target="http_service:d")
    context = ssl.create_default_context()
    kex_module._HELD[context] = ("x25519mlkem768",)
    policy = TransportPolicy(enforce=True, _kex_groups=("x25519mlkem768",))
    client._HttpClient__held["http_service:d"] = (("x25519mlkem768",), context, policy)
    monkeypatch.setenv("HTTP_PROXY", "http://b.example:3128")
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


async def test_a_proxy_scheme_change_refuses_a_new_held_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    client = HttpClient()
    await client.initialize()
    monkeypatch.setenv("HTTP_PROXY", "http://a.example:3128")

    try:
        with pytest.raises(CoreException) as caught:
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=_held_guard("http_service:b"),
            )

        assert caught.value.kind == "configuration"

    finally:
        await client.close()


async def test_an_unchanged_proxy_environment_admits_a_held_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://a.example:3128")
    client = HttpClient()
    await client.initialize()

    try:
        client.admit_service(
            "https://b.example",
            target="http_service:b",
            transport_guard=_held_guard("http_service:b"),
        )

        assert len(client._HttpClient__lanes) == 1

    finally:
        await client.close()


async def test_a_service_joining_an_open_lane_is_unaffected_by_a_proxy_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://a.example:3128")
    client = HttpClient()
    await client.initialize()
    first = _held_guard("http_service:b")
    second = _held_guard("http_service:c")

    try:
        client.admit_service(
            "https://b.example",
            target="http_service:b",
            transport_guard=first,
        )
        lane = client._HttpClient__lanes[0][2]
        monkeypatch.setenv("HTTP_PROXY", "http://b.example:3128")
        client.admit_service(
            "https://c.example",
            target="http_service:c",
            transport_guard=second,
        )

        assert client._HttpClient__lanes[-1][2] is lane
        assert ("https://c.example", "http_service:c") in client._HttpClient__services

    finally:
        await client.close()


async def test_open_time_build_and_routing_follow_the_proxy_at_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://a.example:3128")
    first = HttpClient()
    await first.initialize()
    monkeypatch.setenv("HTTP_PROXY", "http://b.example:3128")
    second = HttpClient()

    try:
        assert first.routes_through_env_proxy
        await second.initialize()
        assert second.routes_through_env_proxy
        second.admit_service(
            "https://b.example",
            target="http_service:b",
            transport_guard=_held_guard("http_service:b"),
        )
        assert first.routes_through_env_proxy

    finally:
        await first.close()
        await second.close()


async def test_a_credentialed_proxy_is_not_exposed_in_the_client_repr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _proxy_env_free(monkeypatch)
    _fake_hold(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://user:secret@proxy.example:3128")
    client = HttpClient()
    await client.initialize()

    try:
        assert "secret" not in repr(client)
        monkeypatch.setenv("HTTP_PROXY", "http://user:other@proxy.example:3128")

        with pytest.raises(CoreException) as caught:
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=_held_guard("http_service:b"),
            )

        assert caught.value.kind == "configuration"

    finally:
        await client.close()
