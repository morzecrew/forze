"""Temporal legs: the facts read from a server address and its TLS setting, and where they are
admitted."""

from __future__ import annotations

import ssl
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import attrs
import pytest

pytest.importorskip("temporalio")

from temporalio.client import TLSConfig

from forze.application.contracts.transport import (
    FLOOR_BELOW,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_temporal.execution.lifecycle import (
    routed_temporal_lifecycle_step,
    temporal_lifecycle_step,
)
from forze_temporal.kernel import transport
from forze_temporal.kernel.client import RoutedTemporalClient, TemporalClient, TemporalConfig
from forze_temporal.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)


def _facts(host: str, tls: bool | TLSConfig) -> tuple[Any, ...]:
    derived = transport.leg(host, tls, target="forze_temporal:t")

    return (
        derived.host,
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
        derived.port,
        derived.accepts_context,
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("host", "tls", "facts", "rules"),
        [
            (
                "temporal.example:7233",
                False,
                ("temporal.example", "tcp", False, None, None, None, 7233, False),
                (PLAINTEXT,),
            ),
            (
                "temporal.example:7233",
                True,
                ("temporal.example", "tcp", True, True, True, TlsFloor.TLS1_2, 7233, False),
                (),
            ),
            (
                "ns.tmprl.cloud:7233",
                TLSConfig(domain="ns.tmprl.cloud"),
                ("ns.tmprl.cloud", "tcp", True, True, True, TlsFloor.TLS1_2, 7233, False),
                (),
            ),
            (
                "temporal.example",
                True,
                ("temporal.example", "tcp", True, True, True, TlsFloor.TLS1_2, 443, False),
                (),
            ),
            (
                "localhost:7233",
                False,
                ("localhost", "loopback", False, None, None, None, 7233, False),
                (),
            ),
            (
                "[::1]:7233",
                False,
                ("::1", "loopback", False, None, None, None, 7233, False),
                (),
            ),
            (
                "https://temporal.example:7233",
                True,
                (None, "tcp", None, None, None, None, None, False),
                (UNDETERMINED,),
            ),
            (
                "temporal.example:99999",
                False,
                ("temporal.example", "tcp", False, None, None, None, None, False),
                (PLAINTEXT,),
            ),
        ],
        ids=[
            "plaintext",
            "tls",
            "tls-config",
            "no-port",
            "loopback",
            "ipv6",
            "scheme",
            "port-out-of-range",
        ],
    )
    def test_facts_and_findings(
        self, host: str, tls: bool | TLSConfig, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(host, tls) == facts
        assert TransportGuard().findings(transport.leg(host, tls, target="t")) == rules

    def test_a_tls13_floor_is_below_what_the_rust_core_negotiates(self) -> None:
        # No option reaches the core's floor, so a policy asking for TLS 1.3 refuses the leg.
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))
        derived = transport.leg("temporal.example:7233", True, target="t")

        assert not derived.policy_context
        assert derived.stack == "rust-core"
        assert guard.findings(derived) == (FLOOR_BELOW,)


class TestWhereItIsAdmitted:
    async def test_a_refused_client_never_connects(self, monkeypatch: pytest.MonkeyPatch) -> None:
        connect = AsyncMock()
        monkeypatch.setattr(client_module.Client, "connect", connect)

        with pytest.raises(CoreException) as caught:
            await TemporalClient().initialize("temporal.example:7233", transport_guard=_ENFORCING)

        assert caught.value.details == {
            "target": "forze_temporal:TemporalClient",
            "rules": [PLAINTEXT],
        }
        connect.assert_not_called()

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = temporal_lifecycle_step(
            "workflows", host="temporal.example:7233", bootstrap_schedules=False
        )
        client = TemporalClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_temporal:workflows"

    async def test_the_routed_step_with_schedules_hands_over_the_guard(self) -> None:
        routed = RoutedTemporalClient(
            secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None
        )
        step = routed_temporal_lifecycle_step("tenant_workflows", client=routed)
        ctx = MagicMock()
        ctx.deps.exists.side_effect = lambda key: key.name == "transport.guard"
        ctx.deps.provide.return_value = _ENFORCING

        await step.startup(ctx)

        assert routed.transport_guard is _ENFORCING
        assert routed.leg_target == "forze_temporal:tenant_workflows"
        await routed.close()

    def test_a_tenant_address_is_its_own_leg(self) -> None:
        routed = RoutedTemporalClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            connection_config=TemporalConfig(tls=True),
        )

        derived = routed.transport_leg("tenant-temporal.example:7233")

        assert derived.target == "forze_temporal:RoutedTemporalClient"
        assert derived.encrypted
        assert TransportGuard().findings(derived) == ()


async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    connect = AsyncMock(return_value=MagicMock())
    monkeypatch.setattr(client_module.Client, "connect", connect)
    client = TemporalClient()
    await client.initialize("temporal.example:7233")

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            "temporal.example:7233", transport_guard=_ENFORCING, transport_target="forze_temporal:r"
        )

    assert caught.value.details == {"target": "forze_temporal:r", "rules": [PLAINTEXT]}
    assert connect.call_count == 1


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


@attrs.define(kw_only=True, eq=False)
class _H2Peer(TlsPeer):
    """The recording peer, offering HTTP/2 by ALPN: the SDK's core drops a TLS connection
    that does not negotiate it before it writes a byte."""

    def _server_context(self) -> ssl.SSLContext | None:
        context = super()._server_context()

        if context is not None:
            context.set_alpn_protocols(["h2"])

        return context


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The peer speaks no gRPC: it records what the client sends after the handshake and closes."""

    async def _open(self, host: str, tls: bool | TLSConfig, guard: TransportGuard) -> None:
        await TemporalClient().initialize(
            host, config=TemporalConfig(tls=tls), transport_guard=guard
        )

    def _tls(self, pki: Pki) -> TLSConfig:
        return TLSConfig(server_root_ca_cert=Path(pki.ca_file).read_bytes())

    async def test_a_good_peer_receives_the_http2_preface(self, pki: Pki) -> None:
        with _H2Peer(mode="good", pki=pki, raw=True) as peer:
            with pytest.raises(RuntimeError):
                await self._open(f"localhost:{peer.port}", self._tls(pki), _enforcing())

        assert bytes(peer.received).startswith(b"PRI * HTTP/2.0")

    async def test_a_tls12_peer_meets_the_core_s_floor(self, pki: Pki) -> None:
        with _H2Peer(mode="tls12", pki=pki, raw=True) as peer:
            with pytest.raises(RuntimeError):
                await self._open(f"localhost:{peer.port}", self._tls(pki), _enforcing())

        assert bytes(peer.received).startswith(b"PRI * HTTP/2.0")

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with _H2Peer(mode=mode, pki=pki, raw=True) as peer:
            with pytest.raises(RuntimeError, match="InvalidCertificate"):
                await self._open(f"localhost:{peer.port}", self._tls(pki), _enforcing())

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_is_refused_before_it_accepts(self, pki: Pki) -> None:
        guard = _enforcing(min_tls=TlsFloor.TLS1_3)

        with _H2Peer(mode="good", pki=pki, raw=True) as peer:
            with pytest.raises(CoreException) as caught:
                await self._open(f"localhost:{peer.port}", self._tls(pki), guard)

        assert caught.value.details["rules"] == [FLOOR_BELOW]
        assert peer.accepts == 0

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki, raw=True) as peer:
            with pytest.raises(CoreException) as caught:
                await self._open(f"localhost:{peer.port}", False, _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["rules"] == [LOCAL_UNDECLARED]
        assert peer.accepts == 0
