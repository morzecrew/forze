"""aiokafka legs: the facts read from a cluster's settings, and where they are admitted (no I/O)."""

from __future__ import annotations

import ssl
from typing import Any, ClassVar
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.transport import (
    FLOOR_BELOW,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException, exc

pytest.importorskip("aiokafka")

from aiokafka.errors import KafkaConnectionError

from forze_kafka.execution.lifecycle import kafka_lifecycle_step
from forze_kafka.kernel import transport
from forze_kafka.kernel.client import KafkaClient, KafkaConfig, RoutedKafkaClient
from forze_kafka.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #


def _mock_guard(policy: TransportPolicy) -> MagicMock:
    """A guard double whose policy every target builds its context from."""

    guard = MagicMock(policy=policy)
    guard.policy_for.return_value = policy

    return guard


_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_SSL = KafkaConfig(security_protocol="SSL")


def _facts(bootstrap: str, config: KafkaConfig) -> tuple[Any, ...]:
    derived = transport.leg(bootstrap, config, target="forze_kafka:t", policy=TransportPolicy())

    return (
        derived.host,
        derived.port,
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
        derived.accepts_context,
    )


class _Recorder:
    built: ClassVar[list[str]] = []

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.built.append(type(self).__name__)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def subscribe(self, **kwargs: Any) -> None:
        return None


class _Producer(_Recorder): ...


class _Admin(_Recorder): ...


class _Consumer(_Recorder): ...


@pytest.fixture
def built(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    monkeypatch.setattr(_Recorder, "built", [])
    monkeypatch.setattr(client_module, "AIOKafkaProducer", _Producer)
    monkeypatch.setattr(client_module, "AIOKafkaAdminClient", _Admin)
    monkeypatch.setattr(client_module, "AIOKafkaConsumer", _Consumer)

    return _Recorder.built


class TestTheLeg:
    @pytest.mark.parametrize(
        ("bootstrap", "config", "facts", "rules"),
        [
            (
                "broker.example:9092",
                KafkaConfig(),
                ("broker.example", 9092, "tcp", False, None, None, None, True),
                (PLAINTEXT,),
            ),
            (
                "kafka-1.example:9093,kafka-2.example:9093",
                _SSL,
                ("kafka-1.example", 9093, "tcp", True, True, True, TlsFloor.TLS1_2, True),
                (),
            ),
            (
                "[::1]:19093",
                KafkaConfig(security_protocol="SASL_SSL", sasl_mechanism="PLAIN"),
                ("::1", 19093, "tcp", True, True, True, TlsFloor.TLS1_2, True),
                (),
            ),
            (
                "broker.example",
                KafkaConfig(security_protocol="SASL_PLAINTEXT", sasl_mechanism="PLAIN"),
                ("broker.example", 9092, "tcp", False, None, None, None, True),
                (PLAINTEXT,),
            ),
        ],
    )
    def test_facts_and_findings(
        self, bootstrap: str, config: KafkaConfig, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(bootstrap, config) == facts
        derived = transport.leg(bootstrap, config, target="t", policy=TransportPolicy())
        assert TransportGuard().findings(derived) == rules

    def test_a_loopback_bootstrap_is_still_a_network_leg(self) -> None:
        # The client goes on to every broker the cluster advertises, wherever it is.
        derived = transport.leg(
            "localhost:9092", KafkaConfig(), target="t", policy=TransportPolicy()
        )

        assert derived.channel == "tcp"
        assert TransportGuard().findings(derived) == (PLAINTEXT,)

    def test_a_tls13_floor_is_met_on_the_policy_s_context(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        derived = transport.leg("broker.example:9093", _SSL, target="t", policy=policy)

        assert derived.policy_context
        assert derived.min_tls is TlsFloor.TLS1_3
        assert TransportGuard(policy=policy).findings(derived) == ()

    def test_without_a_request_the_floor_is_tls12(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        derived = transport.leg("broker.example:9093", _SSL, target="t", policy=TransportPolicy())

        assert TransportGuard(policy=policy).findings(derived) == (FLOOR_BELOW,)

    def test_a_probe_cannot_trust_the_config_s_own_ca_beside_the_policy_s(self) -> None:
        config = KafkaConfig(security_protocol="SSL", ssl_cafile="/own/ca.pem")

        assert transport.leg("b:9093", config, target="t", policy=TransportPolicy()).accepts_context
        policy = TransportPolicy(ca_file="/etc/ca.pem")
        assert not transport.leg("b:9093", config, target="t", policy=policy).accepts_context

    def test_each_bootstrap_server_is_a_leg_in_the_order_listed(self) -> None:
        derived = transport._legs(  # pyright: ignore[reportPrivateUsage]
            "kafka-2.example:9093,kafka-1.example:9094", _SSL, target="t", policy=TransportPolicy()
        )

        assert [(each.host, each.port) for each in derived] == [
            ("kafka-2.example", 9093),
            ("kafka-1.example", 9094),
        ]

    def test_a_bootstrap_that_does_not_parse_names_no_host(self) -> None:
        derived = transport.leg("b:notaport", _SSL, target="t", policy=TransportPolicy())

        assert (derived.host, derived.port) == (None, None)


class TestTheContext:
    def test_none_for_the_plaintext_protocols(self) -> None:
        assert transport.context(KafkaConfig(), TransportPolicy(min_tls=TlsFloor.TLS1_3)) is None

    def test_the_policy_s_floor_reaches_the_context(self) -> None:
        context = transport.context(_SSL, TransportPolicy(min_tls=TlsFloor.TLS1_3))

        assert context is not None
        assert context.minimum_version is ssl.TLSVersion.TLSv1_3
        assert context.verify_mode is ssl.CERT_REQUIRED

    def test_a_policy_ca_file_that_cannot_be_loaded_is_a_configuration_error(
        self, tmp_path: Any
    ) -> None:
        policy = TransportPolicy(ca_file=str(tmp_path / "missing.pem"))

        with pytest.raises(CoreException, match="TransportPolicy.ca_file"):
            transport.context(_SSL, policy)


class TestWhereItIsAdmitted:
    async def test_a_refused_client_builds_nothing(self, built: list[str]) -> None:
        with pytest.raises(CoreException) as caught:
            await KafkaClient().initialize("broker.example:9092", transport_guard=_ENFORCING)

        assert caught.value.details == {"target": "forze_kafka:KafkaClient", "rules": [PLAINTEXT]}
        assert built == []

    async def test_a_refusal_every_server_shares_is_raised_on_the_first(
        self, built: list[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        judged: list[str | None] = []
        admit = TransportGuard.admit

        def spy(self: TransportGuard, leg: Any, **kwargs: Any) -> None:
            judged.append(leg.host)
            admit(self, leg, **kwargs)

        monkeypatch.setattr(TransportGuard, "admit", spy)

        with pytest.raises(CoreException) as caught:
            await KafkaClient().initialize(
                "a.example:9092,b.example:9092", transport_guard=_ENFORCING
            )

        assert caught.value.details == {"target": "forze_kafka:KafkaClient", "rules": [PLAINTEXT]}
        assert judged == ["a.example"]
        assert built == []

    async def test_each_new_consumer_is_admitted_first(self, built: list[str]) -> None:
        guard = _mock_guard(TransportPolicy())
        client = KafkaClient()
        await client.initialize("broker.example:9093", config=_SSL, transport_guard=guard)
        await client.get_consumer(group="g", member="m", topics=["t"])
        await client.get_consumer(group="g", member="m", topics=["t"])
        await client.new_transient_consumer()

        # The client's own, one per consumer built; the cached consumer connects nothing new.
        assert guard.admit.call_count == 3
        assert {call.args[0].target for call in guard.admit.call_args_list} == {
            "forze_kafka:KafkaClient"
        }
        await client.close()

    async def test_a_refused_consumer_is_never_built(self, built: list[str]) -> None:
        refusal = exc.configuration("refused", code=TRANSPORT_REFUSED)
        guard = _mock_guard(TransportPolicy())
        guard.admit.side_effect = [None, refusal, refusal]
        client = KafkaClient()
        await client.initialize("broker.example:9093", config=_SSL, transport_guard=guard)

        with pytest.raises(CoreException):
            await client.get_consumer(group="g", member="m", topics=["t"])

        with pytest.raises(CoreException):
            await client.new_transient_consumer()

        assert "_Consumer" not in built
        await client.close()

    async def test_the_step_judges_under_its_own_name(self, built: list[str]) -> None:
        step = kafka_lifecycle_step("events", bootstrap_servers="broker.example:9092")
        client = KafkaClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_kafka:events"

    def test_a_tenant_cluster_is_its_own_leg(self) -> None:
        routed = RoutedKafkaClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            connection_config=_SSL,
            transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
        )

        derived = routed.transport_leg("tenant-kafka.example:9093")

        assert derived.target == "forze_kafka:RoutedKafkaClient"
        assert derived.min_tls is TlsFloor.TLS1_3


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(built: list[str]) -> None:
    client = KafkaClient()
    await client.initialize("broker.example:9092")

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            "broker.example:9092", transport_guard=_ENFORCING, transport_target="forze_kafka:k"
        )

    assert caught.value.details == {"target": "forze_kafka:k", "rules": [PLAINTEXT]}
    assert built.count("_Producer") == 1
    await client.close()


@pytest.mark.parametrize(
    ("ca_file", "probed"), [("/etc/later-ca.pem", False), (None, True)], ids=["other-ca", "same-ca"]
)
async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
    built: list[str], ca_file: str | None, probed: bool
) -> None:
    # A probe under the later guard trusts its policy's CA file, not the open client's.
    guard = _mock_guard(TransportPolicy(ca_file=ca_file))
    client = KafkaClient()
    await client.initialize("broker.example:9093", config=_SSL)
    await client.initialize("broker.example:9093", config=_SSL, transport_guard=guard)

    assert guard.admit.call_args.args[0].accepts_context is probed
    await client.close()


async def test_a_later_guard_probes_again_once_it_names_the_opening_anchors(
    built: list[str],
) -> None:
    # The open client keeps the context it opened with, whatever CA file a guard in between named.
    between = _mock_guard(TransportPolicy(ca_file="/etc/later-ca.pem"))
    later = _mock_guard(TransportPolicy())
    client = KafkaClient()
    await client.initialize("broker.example:9093", config=_SSL)
    await client.initialize("broker.example:9093", config=_SSL, transport_guard=between)
    await client.initialize("broker.example:9093", config=_SSL, transport_guard=later)

    assert later.admit.call_args.args[0].accepts_context is True
    await client.close()


async def test_a_later_guard_that_refuses_judges_the_consumers_from_then_on(
    built: list[str],
) -> None:
    client = KafkaClient()
    await client.initialize("broker.example:9092")

    with pytest.raises(CoreException):
        await client.initialize("broker.example:9092", transport_guard=_ENFORCING)

    with pytest.raises(CoreException) as caught:
        await client.new_transient_consumer()

    assert caught.value.code == TRANSPORT_REFUSED
    assert "_Consumer" not in built
    await client.close()


async def test_a_later_guard_judges_the_consumers_from_then_on(built: list[str]) -> None:
    guard = _mock_guard(TransportPolicy())
    client = KafkaClient()
    await client.initialize("broker.example:9093", config=_SSL)
    await client.initialize(
        "broker.example:9093", config=_SSL, transport_guard=guard, transport_target="forze_kafka:k"
    )
    await client.new_transient_consumer()

    assert [call.args[0].target for call in guard.admit.call_args_list] == [
        "forze_kafka:k",
        "forze_kafka:k",
    ]
    await client.close()


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The peer speaks no Kafka: it records what a client sends after the handshake and closes."""

    async def _open(
        self, bootstrap: str, guard: TransportGuard, config: KafkaConfig = _SSL
    ) -> None:
        client = KafkaClient()

        try:
            await client.initialize(bootstrap, config=config, transport_guard=guard)

        finally:
            await client.close()

    async def test_the_policy_ca_verifies_a_good_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki, raw=True) as peer:
            with pytest.raises(KafkaConnectionError):
                await self._open(f"localhost:{peer.port}", _enforcing(ca_file=pki.ca_file))

        assert b"aiokafka" in bytes(peer.received)

    async def test_the_config_s_own_ca_file_verifies_a_good_peer(self, pki: Pki) -> None:
        config = KafkaConfig(security_protocol="SSL", ssl_cafile=pki.ca_file)

        with TlsPeer(mode="good", pki=pki, raw=True) as peer:
            with pytest.raises(KafkaConnectionError):
                await self._open(
                    f"localhost:{peer.port}", _enforcing(min_tls=TlsFloor.TLS1_3), config
                )

        assert b"aiokafka" in bytes(peer.received)

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki, raw=True) as peer:
            with pytest.raises(KafkaConnectionError):
                await self._open(f"localhost:{peer.port}", _enforcing(ca_file=pki.ca_file))

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_fails_against_a_tls12_peer(self, pki: Pki) -> None:
        guard = _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        with TlsPeer(mode="tls12", pki=pki, raw=True) as peer:
            with pytest.raises(KafkaConnectionError):
                await self._open(f"localhost:{peer.port}", guard)

        assert bytes(peer.received) == b""

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki, raw=True) as peer:
            with pytest.raises(CoreException) as caught:
                await self._open(f"localhost:{peer.port}", _enforcing(), KafkaConfig())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
