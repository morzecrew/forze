"""Meilisearch legs: the facts read from the server URL, the policy's context, and where they
are admitted."""

from __future__ import annotations

import ssl
import subprocess
import sys
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import httpx2
import pytest

from forze.application.contracts.transport import (
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_meilisearch.execution.lifecycle import meilisearch_lifecycle_step
from forze_meilisearch.kernel import transport
from forze_meilisearch.kernel.client import (
    MeilisearchClient,
    MeilisearchConfig,
    MeilisearchRoutingCredentials,
    RoutedMeilisearchClient,
)
from forze_meilisearch.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PLAINTEXT = "http://search-3108.example:7700"


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ):
        monkeypatch.delenv(name, raising=False)


def _facts(url: str) -> tuple[Any, ...]:
    derived = transport.leg(url, target="forze_meilisearch:t", policy=TransportPolicy())

    return (
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.min_tls,
        derived.port,
        derived.accepts_context,
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("url", "facts", "rules"),
        [
            (_PLAINTEXT, ("tcp", False, None, None, 7700, True), (PLAINTEXT,)),
            (
                "https://search.example",
                ("tcp", True, True, TlsFloor.TLS1_2, 443, True),
                (),
            ),
            ("http://localhost:7700", ("loopback", False, None, None, 7700, True), ()),
            ("ftp://search.example", ("tcp", None, None, None, None, True), (UNDETERMINED,)),
        ],
    )
    def test_facts_and_findings(
        self, url: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(url) == facts
        derived = transport.leg(url, target="t", policy=TransportPolicy())
        assert TransportGuard().findings(derived) == rules

    def test_a_tls13_floor_is_met_on_the_policy_s_context(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        derived = transport.leg("https://search.example", target="t", policy=policy)

        assert derived.policy_context
        assert derived.min_tls is TlsFloor.TLS1_3
        assert TransportGuard(policy=policy).findings(derived) == ()

    def test_an_environment_proxy_carries_the_leg(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:3128")
        derived = transport.leg("https://localhost:7700", target="t", policy=TransportPolicy())

        assert derived.proxied
        assert derived.channel == "tcp"


class TestTheVerify:
    def test_the_policy_s_context_when_it_asks_for_one(self) -> None:
        verify = transport.verify(TransportPolicy(min_tls=TlsFloor.TLS1_3))

        assert isinstance(verify, ssl.SSLContext)
        assert verify.minimum_version is ssl.TLSVersion.TLSv1_3

    def test_httpx_s_own_without_a_request(self) -> None:
        assert transport.verify(TransportPolicy()) is True

    def test_a_floor_alone_keeps_the_sdk_s_anchors(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # The SDK verifies on httpx2's default context: the system's store, not certifi's.
        built: list[ssl.SSLContext] = []
        sdk_default = httpx2.create_ssl_context

        def spy() -> ssl.SSLContext:
            built.append(sdk_default())
            return built[-1]

        monkeypatch.setattr(httpx2, "create_ssl_context", spy)
        verify = transport.verify(TransportPolicy(min_tls=TlsFloor.TLS1_3))
        derived = transport.leg("https://search.example", target="t", policy=TransportPolicy())

        assert built == [verify]
        assert derived.driver_default is spy

    def test_the_reader_needs_no_package_the_extra_does_not_install(self) -> None:
        # The extra installs the SDK, which brings httpx2; httpx comes only with other extras.
        code = "import sys; sys.modules['httpx'] = None; import forze_meilisearch.kernel.transport"
        result = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, check=False
        )

        assert result.returncode == 0, result.stderr


class TestWhereItIsAdmitted:
    async def test_a_refused_client_is_never_built(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock()
        monkeypatch.setattr(client_module, "AsyncClient", built)

        with pytest.raises(CoreException) as caught:
            await MeilisearchClient().initialize(_PLAINTEXT, "key", transport_guard=_ENFORCING)

        assert caught.value.details == {
            "target": "forze_meilisearch:MeilisearchClient",
            "rules": [PLAINTEXT],
        }
        built.assert_not_called()

    async def test_the_client_verifies_with_the_policy_s_context(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        built = MagicMock()
        monkeypatch.setattr(client_module, "AsyncClient", built)
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))

        await MeilisearchClient().initialize("https://search.example", transport_guard=guard)

        assert built.call_args.kwargs["verify"].minimum_version is ssl.TLSVersion.TLSv1_3

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = meilisearch_lifecycle_step("search", url=_PLAINTEXT)
        client = MeilisearchClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_meilisearch:search"

    def test_a_tenant_url_is_its_own_leg(self) -> None:
        routed = RoutedMeilisearchClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
        )

        derived = routed.transport_leg(
            MeilisearchRoutingCredentials(url="https://tenant-search.example")
        )

        assert derived.target == "forze_meilisearch:RoutedMeilisearchClient"
        assert derived.min_tls is TlsFloor.TLS1_3
        plaintext = routed.transport_leg(MeilisearchRoutingCredentials(url=_PLAINTEXT))
        assert TransportGuard().findings(plaintext) == (PLAINTEXT,)


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    built = MagicMock()
    monkeypatch.setattr(client_module, "AsyncClient", built)
    client = MeilisearchClient()
    await client.initialize(_PLAINTEXT)

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            _PLAINTEXT, transport_guard=_ENFORCING, transport_target="forze_meilisearch:r"
        )

    assert caught.value.details == {"target": "forze_meilisearch:r", "rules": [PLAINTEXT]}
    assert built.call_count == 1


@pytest.mark.parametrize(
    ("ca_file", "probed"), [("/etc/later-ca.pem", False), (None, True)], ids=["other-ca", "same-ca"]
)
async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
    monkeypatch: pytest.MonkeyPatch, ca_file: str | None, probed: bool
) -> None:
    monkeypatch.setattr(client_module, "AsyncClient", MagicMock())
    guard = MagicMock(policy=TransportPolicy(ca_file=ca_file))
    client = MeilisearchClient()
    await client.initialize("https://search.example")
    await client.initialize("https://search.example", transport_guard=guard)

    assert guard.admit.call_args.args[0].accepts_context is probed


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The peer answers every request with ``{}`` and records what the client sent."""

    async def _health(self, url: str, guard: TransportGuard) -> tuple[str, bool]:
        client = MeilisearchClient()
        config = MeilisearchConfig(timeout=timedelta(seconds=3))
        await client.initialize(url, "canary-5b9e", config=config, transport_guard=guard)

        try:
            return await client.health()

        finally:
            await client.close()

    async def test_the_policy_ca_verifies_a_good_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            await self._health(peer.url, _enforcing(ca_file=pki.ca_file))

        assert b"Bearer canary-5b9e" in bytes(peer.received)

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            _, ok = await self._health(peer.url, _enforcing(ca_file=pki.ca_file))

        assert not ok
        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_fails_against_a_tls12_peer(self, pki: Pki) -> None:
        guard = _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        with TlsPeer(mode="tls12", pki=pki) as peer:
            _, ok = await self._health(peer.url, guard)

        assert not ok
        assert bytes(peer.received) == b""

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await self._health(peer.url, _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
