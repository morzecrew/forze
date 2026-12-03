"""The client address at the edge: the peer, or the address trusted proxies name, walked from
the right so a client never chooses its own."""

from __future__ import annotations

from ipaddress import IPv4Address, IPv6Address, ip_address
from types import SimpleNamespace
from typing import Any

import pytest

from forze.base.exceptions import CoreException
from forze.testing import context_from_modules
from forze_fastapi.middlewares import (
    InvocationMetadataMiddleware,
    TrustedProxies,
    client_address,
)
from forze_fastapi.middlewares import address as client_address_module
from forze_mock import MockDepsModule

pytestmark = pytest.mark.unit

# ----------------------- #

PROXY = "10.0.0.5"
EDGE = TrustedProxies.parse(["10.0.0.0/8", "fd00::/8"])


def _scope(peer: str | None, *forwarded: str, header: str = "x-forwarded-for") -> dict[str, Any]:
    return {
        "type": "http",
        "client": None if peer is None else (peer, 4711),
        "headers": [(header.encode(), value.encode()) for value in forwarded],
    }


@pytest.fixture
def warnings(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    caught: list[str] = []
    monkeypatch.setattr(
        client_address_module,
        "_logger",
        SimpleNamespace(warning=lambda event, **extras: caught.append(event)),
    )
    client_address_module._warn_malformed.cache_clear()  # pyright: ignore[reportPrivateUsage]
    client_address_module._warn_private_peer.cache_clear()  # pyright: ignore[reportPrivateUsage]

    return caught


def _ip(value: str) -> IPv4Address | IPv6Address:
    return ip_address(value)


# ....................... #


class TestDerivation:
    def test_without_trusted_proxies_the_peer_is_the_client(self) -> None:
        scope = _scope("198.51.100.7", "203.0.113.1")

        assert client_address(scope, TrustedProxies()) == _ip("198.51.100.7")

    def test_one_trusted_hop_names_the_client(self) -> None:
        assert client_address(_scope(PROXY, "198.51.100.7"), EDGE) == _ip("198.51.100.7")

    def test_several_trusted_hops_are_walked_from_the_right(self) -> None:
        scope = _scope(PROXY, "198.51.100.7, 10.1.1.1, 10.2.2.2")

        assert client_address(scope, EDGE) == _ip("198.51.100.7")

    def test_a_spoofed_left_entry_is_never_reached(self) -> None:
        scope = _scope(PROXY, "1.2.3.4, 198.51.100.7")

        assert client_address(scope, EDGE) == _ip("198.51.100.7")

    def test_an_untrusted_peer_ignores_the_header(self) -> None:
        assert client_address(_scope("198.51.100.7", "1.2.3.4"), EDGE) == _ip("198.51.100.7")

    def test_when_every_hop_is_trusted_the_leftmost_is_the_client(self) -> None:
        assert client_address(_scope(PROXY, "10.9.9.9, 10.1.1.1"), EDGE) == _ip("10.9.9.9")

    def test_a_trusted_peer_without_the_header_is_the_client(self) -> None:
        assert client_address(_scope(PROXY), EDGE) == _ip(PROXY)

    def test_several_header_instances_are_joined_in_order(self) -> None:
        scope = _scope(PROXY, "1.2.3.4, 198.51.100.7", "10.1.1.1")

        assert client_address(scope, EDGE) == _ip("198.51.100.7")

    @pytest.mark.parametrize(
        ("entry", "expected"),
        [
            ("198.51.100.7:4711", "198.51.100.7"),
            ("[2001:db8::1]:443", "2001:db8::1"),
            ("[2001:db8::1]", "2001:db8::1"),
            ("2001:db8::1", "2001:db8::1"),
            ("::ffff:203.0.113.7", "203.0.113.7"),
            ("fe80::1%eth0", "fe80::1"),
        ],
    )
    def test_entries_may_carry_ports_brackets_mappings_and_zones(
        self, entry: str, expected: str
    ) -> None:
        assert client_address(_scope(PROXY, entry), EDGE) == _ip(expected)

    def test_a_mapped_peer_is_unmapped(self) -> None:
        assert client_address(_scope("::ffff:10.0.0.5", "198.51.100.7"), EDGE) == _ip(
            "198.51.100.7"
        )

    @pytest.mark.parametrize("entry", ["unknown", "198.51.100.7:http", "[2001:db8::1]x", ""])
    def test_a_malformed_entry_gives_no_address_and_warns_once(
        self, entry: str, warnings: list[str]
    ) -> None:
        scope = _scope(PROXY, f"198.51.100.7, {entry}")

        assert client_address(scope, EDGE) is None
        assert client_address(scope, EDGE) is None
        assert len(warnings) == 1

    def test_a_peer_that_is_not_an_address_gives_none(self) -> None:
        assert client_address(_scope("testclient", "198.51.100.7"), EDGE) is None

    def test_a_unix_socket_peer_is_trusted_only_when_listed(self) -> None:
        scope = _scope(None, "198.51.100.7")

        assert client_address(scope, EDGE) is None
        assert client_address(scope, TrustedProxies.parse(["unix"])) == _ip("198.51.100.7")

    def test_a_custom_header(self) -> None:
        scope = _scope(PROXY, "198.51.100.7", header="x-real-client")

        assert client_address(scope, EDGE, forwarded_header="X-Real-Client") == _ip(
            "198.51.100.7"
        )
        assert client_address(scope, EDGE) == _ip(PROXY)

    @pytest.mark.parametrize("peer", ["127.0.0.1", "10.0.0.5", "::1"])
    def test_a_private_peer_without_trusted_proxies_warns_once(
        self, peer: str, warnings: list[str]
    ) -> None:
        client_address(_scope(peer), TrustedProxies())
        client_address(_scope(peer), TrustedProxies())

        assert len(warnings) == 1

    def test_a_public_peer_does_not_warn(self, warnings: list[str]) -> None:
        # Not a documentation range: Python counts those as private.
        client_address(_scope("2.2.2.2"), TrustedProxies())

        assert warnings == []


class TestTrust:
    @pytest.mark.parametrize(
        "networks",
        [
            ["0.0.0.0/0"],
            ["::/0"],
            ["0.0.0.0/1", "128.0.0.0/1"],
            ["::/1", "8000::/1"],
            ["::ffff:0.0.0.0/96"],
        ],
    )
    def test_trusting_every_peer_is_refused(self, networks: list[str]) -> None:
        with pytest.raises(CoreException) as refused:
            TrustedProxies.parse(["10.0.0.0/8", *networks])

        assert refused.value.code == "source_trust_all_refused"

    @pytest.mark.parametrize("entry", ["::ffff:10.0.0.0/104", "::ffff:10.0.0.5"])
    def test_a_mapped_proxy_entry_trusts_the_proxy(self, entry: str) -> None:
        trusted = TrustedProxies.parse([entry])

        assert client_address(_scope("::ffff:10.0.0.5", "198.51.100.7"), trusted) == _ip(
            "198.51.100.7"
        )
        assert client_address(_scope("10.0.0.5", "198.51.100.7"), trusted) == _ip(
            "198.51.100.7"
        )

    def test_an_entry_that_is_not_a_network_is_refused(self) -> None:
        with pytest.raises(CoreException) as refused:
            TrustedProxies.parse(["proxy.internal"])

        assert refused.value.code == "source_trust_invalid"

    def test_the_middleware_refuses_at_construction(self) -> None:
        with pytest.raises(CoreException):
            InvocationMetadataMiddleware(
                app=lambda *a: None,  # type: ignore[arg-type]
                ctx_dep=lambda: None,  # type: ignore[arg-type,return-value]
                trusted_proxies=["0.0.0.0/0"],
            )


# ....................... #


async def test_the_middleware_binds_the_address_for_the_request() -> None:
    ctx = context_from_modules(MockDepsModule())
    seen: list[object] = []

    async def app(scope: Any, receive: Any, send: Any) -> None:
        seen.append(ctx.inv_ctx.get_client_address())

    middleware = InvocationMetadataMiddleware(
        app, ctx_dep=lambda: ctx, trusted_proxies=["10.0.0.0/8"]
    )

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b""}

    async def send(message: Any) -> None:
        _ = message

    scope = _scope(PROXY, "198.51.100.7") | {"method": "GET", "path": "/", "query_string": b""}
    await middleware(scope, receive, send)

    assert seen == [_ip("198.51.100.7")]
    assert ctx.inv_ctx.get_client_address() is None, "unbound once the request ends"
