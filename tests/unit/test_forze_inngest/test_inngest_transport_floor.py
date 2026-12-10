"""Inngest legs: the facts read from the SDK client's origins, and where they are admitted."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import inngest
import pytest
from inngest._internal import errors
from inngest._internal.client_lib import client as sdk_client_module

from forze.application.contracts.transport import (
    FLOOR_BELOW,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_inngest.execution.lifecycle import inngest_lifecycle_step
from forze_inngest.kernel import transport
from forze_inngest.kernel.client import (
    InngestClient,
    InngestConfig,
    InngestRoutingCredentials,
    RoutedInngestClient,
)
from forze_inngest.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_ORIGIN_VARS = (
    "INNGEST_DEV",
    "INNGEST_BASE_URL",
    "INNGEST_API_BASE_URL",
    "INNGEST_EVENT_API_BASE_URL",
)
_PROXY_VARS = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (*_ORIGIN_VARS, *_PROXY_VARS):
        monkeypatch.delenv(name, raising=False)


def _client(*, production: bool = True) -> InngestClient:
    return InngestClient(
        app_id="forze-transport-test",
        config=InngestConfig(is_production=production, event_key="ek-canary-41d7"),
    )


def _facts(production: bool) -> list[tuple[Any, ...]]:
    return [
        (
            leg.host,
            leg.channel,
            leg.encrypted,
            leg.verifies_chain,
            leg.min_tls,
            leg.port,
            leg.proxied,
            leg.accepts_context,
        )
        for leg in transport.legs(_client(production=production).native, target="t")
    ]


class TestTheLegs:
    def test_inngest_cloud_is_verified_tls(self) -> None:
        assert _facts(True) == [
            ("inn.gs", "tcp", True, True, TlsFloor.TLS1_2, 443, False, False),
            ("api.inngest.com", "tcp", True, True, TlsFloor.TLS1_2, 443, False, False),
        ]

    def test_the_dev_server_is_local_plaintext(self) -> None:
        legs = transport.legs(_client(production=False).native, target="t")

        assert [(leg.channel, leg.encrypted, leg.port) for leg in legs] == [
            ("loopback", False, 8288),
            ("loopback", False, 8288),
        ]
        assert TransportGuard(production=True).findings(legs[0]) == (LOCAL_UNDECLARED,)

    def test_an_origin_from_the_environment_is_judged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("INNGEST_EVENT_API_BASE_URL", "http://events.example:8288")
        event_api, api = transport.legs(_client().native, target="t")

        assert (event_api.host, event_api.port) == ("events.example", 8288)
        assert TransportGuard().findings(event_api) == (PLAINTEXT,)
        assert TransportGuard().findings(api) == ()

    def test_an_environment_proxy_carries_the_sdk_s_requests(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:3128")

        assert all(leg.proxied for leg in transport.legs(_client().native, target="t"))

    def test_a_tls13_floor_is_below_what_the_sdk_negotiates(self) -> None:
        # The SDK builds its own httpx clients: the policy's context never reaches them.
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))
        event_api, _ = transport.legs(_client().native, target="t")

        assert not event_api.policy_context
        assert guard.findings(event_api) == (FLOOR_BELOW,)

    def test_the_legs_carry_no_event_key(self) -> None:
        assert "ek-canary-41d7" not in repr(transport.legs(_client().native, target="t"))


class TestWhereTheyAreAdmitted:
    async def test_an_uninitialized_client_is_judged_before_it_sends(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("INNGEST_EVENT_API_BASE_URL", "http://events.example")
        monkeypatch.setattr(client_module, "DEFAULT_TRANSPORT_GUARD", _ENFORCING)
        client = _client()
        send = AsyncMock(return_value=["e1"])
        monkeypatch.setattr(client.native, "send", send)

        with pytest.raises(CoreException) as caught:
            await client.send(inngest.Event(name="app/x"))

        assert caught.value.details == {
            "target": "forze_inngest:InngestClient",
            "rules": [PLAINTEXT],
        }
        send.assert_not_called()

    async def test_the_step_judges_under_its_own_name(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("INNGEST_EVENT_API_BASE_URL", "http://events.example")
        step = inngest_lifecycle_step("events")
        client = _client()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_inngest:events"

    async def test_a_later_guard_judges_the_legs_again(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("INNGEST_EVENT_API_BASE_URL", "http://events.example")
        client = _client()
        await client.initialize()

        with pytest.raises(CoreException) as caught:
            await client.initialize(transport_guard=_ENFORCING, transport_target="forze_inngest:r")

        assert caught.value.details == {"target": "forze_inngest:r", "rules": [PLAINTEXT]}

    def test_a_tenant_s_legs_are_both_its_apis(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("INNGEST_EVENT_API_BASE_URL", "https://events.example")
        monkeypatch.setenv("INNGEST_API_BASE_URL", "https://api.example")
        routed = RoutedInngestClient(
            secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None
        )
        creds = InngestRoutingCredentials(app_id="tenant-app", is_production=False)

        derived = routed.transport_legs(uuid4(), creds)

        assert {leg.target for leg in derived} == {"forze_inngest:RoutedInngestClient"}
        assert [(leg.host, leg.port, leg.encrypted) for leg in derived] == [
            ("events.example", 443, True),
            ("api.example", 443, True),
        ]

    async def test_the_step_hands_a_routed_client_the_runtime_s_guard(self) -> None:
        step = inngest_lifecycle_step("events")
        routed = RoutedInngestClient(
            secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None
        )
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else routed
        )

        await step.startup(ctx)

        assert routed.transport_guard is _ENFORCING
        assert routed.leg_target == "forze_inngest:events"


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The SDK's own httpx clients trust ``SSL_CERT_FILE``, which stands in for its anchors."""

    async def _send(self, monkeypatch: pytest.MonkeyPatch, pki: Pki, url: str) -> list[str]:
        monkeypatch.setenv("SSL_CERT_FILE", pki.ca_file)
        monkeypatch.setenv("INNGEST_EVENT_API_BASE_URL", url)
        # One attempt's worth of waiting: the SDK retries a failed send with backoff.
        monkeypatch.setattr(sdk_client_module, "RETRY_BASE_DELAY", 0)
        client = _client()
        await client.initialize(transport_guard=_enforcing())

        return await client.send(inngest.Event(name="app/canary"))

    async def test_a_good_peer_receives_the_event_key(
        self, monkeypatch: pytest.MonkeyPatch, pki: Pki
    ) -> None:
        with TlsPeer(mode="good", pki=pki, body=b'{"ids": ["e1"], "status": 200}') as peer:
            ids = await self._send(monkeypatch, pki, peer.url)

        assert ids == ["e1"]
        assert b"POST /e/ek-canary-41d7 " in bytes(peer.received)

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(
        self, monkeypatch: pytest.MonkeyPatch, pki: Pki, mode: Any
    ) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(errors.SendEventsError):
                await self._send(monkeypatch, pki, peer.url)

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_plaintext_peer_is_refused_before_it_accepts(
        self, monkeypatch: pytest.MonkeyPatch, pki: Pki
    ) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await self._send(monkeypatch, pki, peer.url)

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["rules"] == [LOCAL_UNDECLARED]
        assert peer.accepts == 0
