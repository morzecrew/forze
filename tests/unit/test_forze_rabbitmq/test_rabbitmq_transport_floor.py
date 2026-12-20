"""aio-pika legs: the facts read from an AMQP URL, the policy's context, and where they are
admitted."""

from __future__ import annotations

import ssl
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiormq.exceptions import AMQPConnectionError

from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_rabbitmq.execution.lifecycle import rabbitmq_lifecycle_step
from forze_rabbitmq.kernel import transport
from forze_rabbitmq.kernel.client import RabbitMQClient, RabbitMQConfig, RoutedRabbitMQClient
from forze_rabbitmq.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #


def _mock_guard(policy: TransportPolicy) -> MagicMock:
    """A guard double whose policy every target builds its context from."""

    guard = MagicMock(policy=policy)
    guard.policy_for.return_value = policy

    return guard


_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PLAINTEXT = "amqp://app:pw-5c1d@broker-2207.example:5672/%2F"
_ASKING = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)


def _facts(url: str) -> tuple[Any, ...]:
    derived = transport.leg(url, target="forze_rabbitmq:t", policy=TransportPolicy())

    return (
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
        ("url", "facts", "rules"),
        [
            ("amqp://broker.example/", ("tcp", False, None, None, None, 5672, False), (PLAINTEXT,)),
            (
                "amqps://broker.example/",
                ("tcp", True, True, True, TlsFloor.TLS1_2, 5671, True),
                (),
            ),
            (
                "amqps://broker.example:15671/?cafile=/own.pem",
                ("tcp", True, True, True, TlsFloor.TLS1_2, 15671, True),
                (),
            ),
            (
                "amqps://broker.example/?no_verify_ssl=1",
                ("tcp", True, False, False, TlsFloor.TLS1_2, 5671, False),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            (
                "amqps://broker.example/?no_verify_ssl=0",
                ("tcp", True, True, True, TlsFloor.TLS1_2, 5671, True),
                (),
            ),
            ("amqp://localhost/", ("loopback", False, None, None, None, 5672, False), ()),
            (
                "http://broker.example/",
                ("tcp", None, None, None, None, None, False),
                (UNDETERMINED,),
            ),
        ],
    )
    def test_facts_and_findings(
        self, url: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(url) == facts
        derived = transport.leg(url, target="forze_rabbitmq:t", policy=TransportPolicy())
        assert TransportGuard().findings(derived) == rules

    def test_a_tls13_floor_is_met_on_the_policy_s_context(self) -> None:
        derived = transport.leg("amqps://broker.example/", target="t", policy=_ASKING)

        assert derived.policy_context
        assert derived.min_tls is TlsFloor.TLS1_3
        assert TransportGuard(policy=_ASKING).findings(derived) == ()

    def test_a_url_asking_only_to_verify_takes_the_policy_s_context(self) -> None:
        # ``no_verify_ssl=0`` asks for what the policy's context does already.
        url = "amqps://broker.example/?no_verify_ssl=0"
        derived = transport.leg(url, target="t", policy=_ASKING)

        assert derived.policy_context
        assert derived.accepts_context
        assert TransportGuard(policy=_ASKING).findings(derived) == ()
        assert transport.context(url, TransportPolicy(min_tls=TlsFloor.TLS1_3)) is not None

    def test_a_url_with_its_own_tls_options_keeps_the_driver_s_context(self) -> None:
        url = "amqps://broker.example/?cafile=/own.pem"
        derived = transport.leg(url, target="t", policy=_ASKING)

        assert not derived.policy_context
        assert TransportGuard(policy=_ASKING).findings(derived) == (FLOOR_BELOW,)
        # A probe would trust the policy's CA file alone, not the one the URL names.
        assert not derived.accepts_context

    @pytest.mark.parametrize(
        ("policy", "probed"),
        [(_ASKING, False), (TransportPolicy(min_tls=TlsFloor.TLS1_3), True)],
        ids=["policy-ca", "no-policy-ca"],
    )
    def test_a_client_certificate_is_probed_only_on_the_driver_s_own_trust(
        self, policy: TransportPolicy, probed: bool
    ) -> None:
        # A policy CA file would replace the driver's context, and its client certificate with it.
        url = "amqps://broker.example/?certfile=/own/cert.pem&keyfile=/own/key.pem"
        derived = transport.leg(url, target="t", policy=policy)

        assert not derived.policy_context
        assert derived.accepts_context is probed

    def test_the_leg_carries_the_host_and_never_the_password(self) -> None:
        derived = transport.leg(_PLAINTEXT, target="t", policy=TransportPolicy())

        assert derived.host == "broker-2207.example"
        assert "pw-5c1d" not in repr(derived)

    def test_a_url_that_does_not_parse_is_refused_without_its_text(self) -> None:
        with pytest.raises(CoreException) as caught:
            transport.leg(
                "amqp://app:pw-77@broker.example:notaport/", target="t", policy=TransportPolicy()
            )

        assert "pw-77" not in caught.value.summary
        assert caught.value.__suppress_context__

    def test_the_driver_default_is_the_context_aiormq_builds(self, tmp_path: Any) -> None:
        derived = transport.leg(
            "amqps://broker.example/?capath=" + str(tmp_path), target="t", policy=TransportPolicy()
        )
        context = derived.driver_default()

        assert context.verify_mode is ssl.CERT_REQUIRED
        assert context.check_hostname


class TestTheContext:
    def test_the_policy_s_context_reaches_a_tls_url_without_options(self) -> None:
        context = transport.context(
            "amqps://broker.example/", TransportPolicy(min_tls=TlsFloor.TLS1_3)
        )

        assert context is not None
        assert context.minimum_version is ssl.TLSVersion.TLSv1_3

    @pytest.mark.parametrize(
        "url",
        [
            "amqp://broker.example/",
            "amqps://broker.example/?cafile=/own.pem",
            "amqps://b/?no_verify_ssl=1",
        ],
        ids=["plaintext", "own-ca", "no-verify"],
    )
    def test_none_off_tls_or_where_the_url_sets_tls_options(self, url: str) -> None:
        assert transport.context(url, _ASKING) is None

    def test_without_a_request_there_is_none(self) -> None:
        assert transport.context("amqps://broker.example/", TransportPolicy()) is None


class TestWhereItIsAdmitted:
    async def test_a_refused_client_never_connects(self, monkeypatch: pytest.MonkeyPatch) -> None:
        connect = AsyncMock()
        monkeypatch.setattr(client_module, "connect_robust", connect)

        with pytest.raises(CoreException) as caught:
            await RabbitMQClient().initialize(_PLAINTEXT, transport_guard=_ENFORCING)

        assert caught.value.details == {
            "target": "forze_rabbitmq:RabbitMQClient",
            "rules": [PLAINTEXT],
        }
        connect.assert_not_called()

    async def test_the_connection_runs_on_the_policy_s_context(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = AsyncMock(side_effect=RuntimeError("stop before connecting"))
        monkeypatch.setattr(client_module, "connect_robust", connect)
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))

        with pytest.raises(RuntimeError):
            await RabbitMQClient().initialize("amqps://broker.example/", transport_guard=guard)

        assert connect.call_args.kwargs["ssl_context"].minimum_version is ssl.TLSVersion.TLSv1_3

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = rabbitmq_lifecycle_step("events", dsn=_PLAINTEXT)
        client = RabbitMQClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_rabbitmq:events"

    def test_a_tenant_url_is_its_own_leg(self) -> None:
        routed = RoutedRabbitMQClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
        )

        derived = routed.transport_leg("amqps://tenant-broker.example/")

        assert derived.target == "forze_rabbitmq:RoutedRabbitMQClient"
        assert derived.min_tls is TlsFloor.TLS1_3
        assert TransportGuard().findings(routed.transport_leg(_PLAINTEXT)) == (PLAINTEXT,)


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = MagicMock(is_closed=False)
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(client_module, "connect_robust", connect)
    client = RabbitMQClient()
    await client.initialize(_PLAINTEXT)

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            _PLAINTEXT, transport_guard=_ENFORCING, transport_target="forze_rabbitmq:r"
        )

    assert caught.value.details == {"target": "forze_rabbitmq:r", "rules": [PLAINTEXT]}
    assert connect.call_count == 1


@pytest.mark.parametrize(
    ("ca_file", "probed"), [("/etc/later-ca.pem", False), (None, True)], ids=["other-ca", "same-ca"]
)
async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
    monkeypatch: pytest.MonkeyPatch, ca_file: str | None, probed: bool
) -> None:
    # A probe under the later guard trusts its policy's CA file, not the open client's.
    connect = AsyncMock(return_value=MagicMock(is_closed=False))
    monkeypatch.setattr(client_module, "connect_robust", connect)
    guard = _mock_guard(TransportPolicy(ca_file=ca_file))
    client = RabbitMQClient()
    await client.initialize("amqps://broker.example/")
    await client.initialize("amqps://broker.example/", transport_guard=guard)

    assert guard.admit.call_args.args[0].accepts_context is probed


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The peer speaks no AMQP: it records what a client sends after the handshake and closes."""

    async def _open(self, url: str, guard: TransportGuard) -> None:
        config = RabbitMQConfig(connect_timeout=timedelta(seconds=3))
        await RabbitMQClient().initialize(url, config=config, transport_guard=guard)

    async def test_the_policy_ca_verifies_a_good_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki, raw=True) as peer:
            with pytest.raises(AMQPConnectionError):
                await self._open(f"amqps://localhost:{peer.port}/", _enforcing(ca_file=pki.ca_file))

        assert bytes(peer.received).startswith(b"AMQP")

    async def test_a_ca_file_the_url_names_verifies_a_good_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki, raw=True) as peer:
            with pytest.raises(AMQPConnectionError):
                await self._open(
                    f"amqps://localhost:{peer.port}/?cafile={pki.ca_file}", _enforcing()
                )

        assert bytes(peer.received).startswith(b"AMQP")

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki, raw=True) as peer:
            with pytest.raises(AMQPConnectionError, match="CERTIFICATE_VERIFY_FAILED"):
                await self._open(f"amqps://localhost:{peer.port}/", _enforcing(ca_file=pki.ca_file))

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_fails_against_a_tls12_peer(self, pki: Pki) -> None:
        guard = _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        with TlsPeer(mode="tls12", pki=pki, raw=True) as peer:
            with pytest.raises(AMQPConnectionError):
                await self._open(f"amqps://localhost:{peer.port}/", guard)

        assert bytes(peer.received) == b""

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki, raw=True) as peer:
            with pytest.raises(CoreException) as caught:
                await self._open(f"amqp://app:canary-7e2a@localhost:{peer.port}/", _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
