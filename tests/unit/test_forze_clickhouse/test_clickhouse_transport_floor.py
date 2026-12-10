"""ClickHouse legs: the facts read from the connection settings, the CA fill, and where they
are admitted."""

from __future__ import annotations

from base64 import b64encode
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from clickhouse_connect.driver.exceptions import (  # type: ignore[import-untyped]
    OperationalError,
)

from forze.application.contracts.transport import (
    FLOOR_BELOW,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_clickhouse.execution.lifecycle import clickhouse_lifecycle_step
from forze_clickhouse.kernel import transport
from forze_clickhouse.kernel.client import (
    ClickHouseClient,
    ClickHouseConfig,
    ClickHouseRoutingCredentials,
    RoutedClickHouseClient,
)
from forze_clickhouse.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PLAINTEXT = ClickHouseConfig(host="olap-6610.example", password="pw-6610")


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)


def _facts(config: ClickHouseConfig) -> tuple[Any, ...]:
    derived = transport.leg(config, target="forze_clickhouse:t")

    return (
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
        derived.policy_context,
        derived.port,
        derived.accepts_context,
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("config", "facts", "rules"),
        [
            (_PLAINTEXT, ("tcp", False, None, None, None, False, 8123, False), (PLAINTEXT,)),
            (
                ClickHouseConfig(host="olap.example", port=8443, secure=True),
                ("tcp", True, True, True, TlsFloor.TLS1_2, False, 8443, False),
                (),
            ),
            (
                ClickHouseConfig(host="localhost"),
                ("loopback", False, None, None, None, False, 8123, False),
                (),
            ),
            # clickhouse-connect infers HTTPS from these ports when `secure` is off.
            (
                ClickHouseConfig(host="olap.example", port=8443),
                ("tcp", True, True, True, TlsFloor.TLS1_2, False, 8443, False),
                (),
            ),
            (
                ClickHouseConfig(host="olap.example", port=443),
                ("tcp", True, True, True, TlsFloor.TLS1_2, False, 443, False),
                (),
            ),
        ],
        ids=["plaintext", "secure", "loopback", "port-8443", "port-443"],
    )
    def test_facts_and_findings(
        self, config: ClickHouseConfig, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(config) == facts
        assert TransportGuard().findings(transport.leg(config, target="t")) == rules

    def test_the_leg_never_carries_the_password(self) -> None:
        derived = transport.leg(_PLAINTEXT, target="t")

        assert derived.host == "olap-6610.example"
        assert "pw-6610" not in repr(derived)

    def test_a_tls13_floor_is_below_the_driver_s_context(self) -> None:
        # clickhouse-connect builds its own context and takes none from forze.
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        derived = transport.leg(ClickHouseConfig(host="olap.example", secure=True), target="t")

        assert TransportGuard(policy=policy).findings(derived) == (FLOOR_BELOW,)

    @pytest.mark.parametrize(
        ("no_proxy", "proxied"), [(None, True), ("localhost", False)], ids=["proxy", "no-proxy"]
    )
    def test_an_environment_proxy_carries_the_leg_unless_no_proxy_names_it(
        self, monkeypatch: pytest.MonkeyPatch, no_proxy: str | None, proxied: bool
    ) -> None:
        monkeypatch.setenv("https_proxy", "http://proxy.example:3128")

        if no_proxy is not None:
            monkeypatch.setenv("no_proxy", no_proxy)

        derived = transport.leg(ClickHouseConfig(host="localhost", secure=True), target="t")

        assert derived.proxied is proxied
        assert derived.channel == ("tcp" if proxied else "loopback")


class TestTheCaFill:
    def test_the_policy_s_ca_file_on_tls(self) -> None:
        policy = TransportPolicy(ca_file="/etc/ca.pem")

        assert transport.ca_cert(ClickHouseConfig(secure=True), policy) == "/etc/ca.pem"

    def test_the_policy_s_ca_file_on_a_port_the_driver_reads_as_tls(self) -> None:
        policy = TransportPolicy(ca_file="/etc/ca.pem")

        assert transport.ca_cert(ClickHouseConfig(port=8443), policy) == "/etc/ca.pem"

    def test_none_off_tls_or_without_one(self) -> None:
        assert transport.ca_cert(ClickHouseConfig(), TransportPolicy(ca_file="/etc/ca.pem")) is None
        assert transport.ca_cert(ClickHouseConfig(secure=True), TransportPolicy()) is None


class TestWhereItIsAdmitted:
    async def test_a_refused_client_never_connects(self, monkeypatch: pytest.MonkeyPatch) -> None:
        create = AsyncMock()
        monkeypatch.setattr(client_module, "create_async_client", create)

        with pytest.raises(CoreException) as caught:
            await ClickHouseClient().initialize(_PLAINTEXT, transport_guard=_ENFORCING)

        assert caught.value.details == {
            "target": "forze_clickhouse:ClickHouseClient",
            "rules": [PLAINTEXT],
        }
        create.assert_not_called()

    async def test_the_policy_s_ca_file_reaches_the_driver(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        create = AsyncMock()
        monkeypatch.setattr(client_module, "create_async_client", create)
        guard = TransportGuard(policy=TransportPolicy(ca_file="/etc/ca.pem"))

        await ClickHouseClient().initialize(
            ClickHouseConfig(host="olap.example", secure=True), transport_guard=guard
        )

        assert create.call_args.kwargs["ca_cert"] == "/etc/ca.pem"

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = clickhouse_lifecycle_step("olap", connection=_PLAINTEXT)
        client = ClickHouseClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_clickhouse:olap"

    def test_a_tenant_server_is_its_own_leg(self) -> None:
        routed = RoutedClickHouseClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
        )

        derived = routed.transport_leg(
            ClickHouseRoutingCredentials(host="tenant-olap.example", port=8443, secure=True)
        )

        assert derived.target == "forze_clickhouse:RoutedClickHouseClient"
        assert (derived.host, derived.port, derived.encrypted) == (
            "tenant-olap.example",
            8443,
            True,
        )
        plaintext = routed.transport_leg(ClickHouseRoutingCredentials(host="tenant-olap.example"))
        assert TransportGuard().findings(plaintext) == (PLAINTEXT,)


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    create = AsyncMock()
    monkeypatch.setattr(client_module, "create_async_client", create)
    client = ClickHouseClient()
    await client.initialize(_PLAINTEXT)

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            _PLAINTEXT, transport_guard=_ENFORCING, transport_target="forze_clickhouse:r"
        )

    assert caught.value.details == {"target": "forze_clickhouse:r", "rules": [PLAINTEXT]}
    assert create.call_count == 1


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The peer answers every request with ``{}``, which the driver's version query rejects."""

    async def _open(self, port: int, guard: TransportGuard, *, secure: bool = True) -> None:
        config = ClickHouseConfig(
            host="localhost",
            port=port,
            secure=secure,
            password="canary-0c4d",
            timeout=timedelta(seconds=3),
        )
        await ClickHouseClient().initialize(config, transport_guard=guard)

    async def test_the_policy_ca_verifies_a_good_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            with pytest.raises(OperationalError):
                await self._open(peer.port, _enforcing(ca_file=pki.ca_file))

        assert b64encode(b"default:canary-0c4d") in bytes(peer.received)

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(OperationalError):
                await self._open(peer.port, _enforcing(ca_file=pki.ca_file))

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_is_refused_before_it_accepts(self, pki: Pki) -> None:
        guard = _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        with TlsPeer(mode="tls12", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await self._open(peer.port, guard)

        assert caught.value.details["rules"] == [FLOOR_BELOW]
        assert peer.accepts == 0

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await self._open(peer.port, _enforcing(), secure=False)

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
