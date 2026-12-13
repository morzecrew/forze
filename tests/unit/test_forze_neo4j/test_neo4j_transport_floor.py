"""Neo4j legs: the facts read from a URI scheme, the policy's context, and where they are
admitted."""

from __future__ import annotations

import ssl
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from pydantic import SecretStr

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
from forze_neo4j.execution.lifecycle import neo4j_lifecycle_step
from forze_neo4j.kernel import transport
from forze_neo4j.kernel.client import (
    Neo4jClient,
    Neo4jConfig,
    Neo4jRoutingCredentials,
    RoutedNeo4jClient,
)
from forze_neo4j.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PLAINTEXT = "bolt://graph-4471.example:7687"
_ASKING = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)
_BOLT_MAGIC = b"\x60\x60\xb0\x17"


def _facts(uri: str) -> tuple[Any, ...]:
    derived = transport.leg(uri, target="forze_neo4j:t", policy=TransportPolicy())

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
        ("uri", "facts", "rules"),
        [
            (_PLAINTEXT, ("tcp", False, None, None, None, 7687, False), (PLAINTEXT,)),
            (
                "neo4j+s://graph.example",
                ("tcp", True, True, True, TlsFloor.TLS1_2, 7687, True),
                (),
            ),
            (
                "bolt+s://graph.example:7473",
                ("tcp", True, True, True, TlsFloor.TLS1_2, 7473, True),
                (),
            ),
            (
                "bolt+ssc://graph.example",
                ("tcp", True, False, False, TlsFloor.TLS1_2, 7687, False),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            (
                "https://graph.example",
                ("tcp", True, True, True, TlsFloor.TLS1_2, 443, True),
                (),
            ),
            ("http://graph.example", ("tcp", False, None, None, None, 80, False), (PLAINTEXT,)),
            ("bolt://localhost", ("loopback", False, None, None, None, 7687, False), ()),
            ("bolt://", ("loopback", False, None, None, None, 7687, False), ()),
            (
                "bolt+routing://graph.example",
                ("tcp", None, None, None, None, None, False),
                (UNDETERMINED,),
            ),
            # A port out of range hides the host, never the scheme's plaintext.
            (
                "bolt://graph.example:99999",
                ("tcp", False, None, None, None, None, False),
                (PLAINTEXT,),
            ),
        ],
    )
    def test_facts_and_findings(
        self, uri: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(uri) == facts
        derived = transport.leg(uri, target="t", policy=TransportPolicy())
        assert TransportGuard().findings(derived) == rules

    def test_a_routing_scheme_is_never_local(self) -> None:
        # The router hands the driver the cluster's members, wherever they are.
        derived = transport.leg("neo4j://localhost", target="t", policy=TransportPolicy())

        assert derived.channel == "tcp"
        assert TransportGuard().findings(derived) == (PLAINTEXT,)

    def test_a_tls13_floor_is_met_on_the_policy_s_context(self) -> None:
        derived = transport.leg("neo4j+s://graph.example", target="t", policy=_ASKING)

        assert derived.policy_context
        assert derived.min_tls is TlsFloor.TLS1_3
        assert TransportGuard(policy=_ASKING).findings(derived) == ()

    def test_verification_off_keeps_the_driver_s_context(self) -> None:
        derived = transport.leg("bolt+ssc://graph.example", target="t", policy=_ASKING)

        assert not derived.policy_context
        assert TransportGuard(policy=_ASKING).findings(derived) == (
            CHAIN_OFF,
            HOSTNAME_OFF,
            FLOOR_BELOW,
        )


class TestTheConnect:
    @pytest.mark.parametrize(
        ("uri", "plain"),
        [
            ("neo4j+s://graph.example:7687?region=eu", "neo4j://graph.example:7687?region=eu"),
            ("bolt+s://graph.example", "bolt://graph.example"),
            ("https://graph.example/db", "http://graph.example/db"),
        ],
    )
    def test_a_verifying_scheme_runs_as_its_plain_one_on_the_policy_s_context(
        self, uri: str, plain: str
    ) -> None:
        given, options = transport.connect(uri, TransportPolicy(min_tls=TlsFloor.TLS1_3))

        assert given == plain
        assert options["encrypted"] is True
        assert options["ssl_context"].minimum_version is ssl.TLSVersion.TLSv1_3

    @pytest.mark.parametrize(
        ("uri", "policy"),
        [
            ("bolt+s://graph.example", TransportPolicy()),
            ("bolt+ssc://graph.example", _ASKING),
            (_PLAINTEXT, _ASKING),
        ],
        ids=["no-request", "no-verify", "plaintext"],
    )
    def test_any_other_uri_is_given_as_it_is(self, uri: str, policy: TransportPolicy) -> None:
        assert transport.connect(uri, policy) == (uri, {})


class TestWhereItIsAdmitted:
    async def test_a_refused_client_never_creates_a_driver(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        graph = MagicMock()
        monkeypatch.setattr(client_module, "AsyncGraphDatabase", graph)

        with pytest.raises(CoreException) as caught:
            await Neo4jClient().initialize(_PLAINTEXT, transport_guard=_ENFORCING)

        assert caught.value.details == {"target": "forze_neo4j:Neo4jClient", "rules": [PLAINTEXT]}
        graph.driver.assert_not_called()

    async def test_the_driver_runs_on_the_policy_s_context(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        graph = MagicMock()
        monkeypatch.setattr(client_module, "AsyncGraphDatabase", graph)
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))

        await Neo4jClient().initialize("neo4j+s://graph.example", transport_guard=guard)

        assert graph.driver.call_args.args[0] == "neo4j://graph.example"
        context = graph.driver.call_args.kwargs["ssl_context"]
        assert context.minimum_version is ssl.TLSVersion.TLSv1_3

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = neo4j_lifecycle_step("graph", uri=_PLAINTEXT)
        client = Neo4jClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_neo4j:graph"

    def test_a_tenant_uri_is_its_own_leg(self) -> None:
        routed = RoutedNeo4jClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
        )

        derived = routed.transport_leg(
            Neo4jRoutingCredentials(uri=SecretStr("neo4j+s://tenant-graph.example"))
        )

        assert derived.target == "forze_neo4j:RoutedNeo4jClient"
        assert derived.min_tls is TlsFloor.TLS1_3
        plaintext = routed.transport_leg(Neo4jRoutingCredentials(uri=SecretStr(_PLAINTEXT)))
        assert TransportGuard().findings(plaintext) == (PLAINTEXT,)

    async def test_a_tenant_s_client_opens_under_the_routed_guard_and_target(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        graph = MagicMock()
        monkeypatch.setattr(client_module, "AsyncGraphDatabase", graph)
        routed = RoutedNeo4jClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_guard=_ENFORCING,
        )
        creds = Neo4jRoutingCredentials(
            uri=SecretStr(_PLAINTEXT), username="u", password=SecretStr("p")
        )

        with pytest.raises(CoreException) as caught:
            await routed.initialize_client(uuid4(), creds)

        assert caught.value.details == {
            "target": "forze_neo4j:RoutedNeo4jClient",
            "rules": [PLAINTEXT],
        }
        graph.driver.assert_not_called()


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    graph = MagicMock()
    monkeypatch.setattr(client_module, "AsyncGraphDatabase", graph)
    client = Neo4jClient()
    await client.initialize(_PLAINTEXT)

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            _PLAINTEXT, transport_guard=_ENFORCING, transport_target="forze_neo4j:r"
        )

    assert caught.value.details == {"target": "forze_neo4j:r", "rules": [PLAINTEXT]}
    assert graph.driver.call_count == 1


@pytest.mark.parametrize(
    ("ca_file", "probed"), [("/etc/later-ca.pem", False), (None, True)], ids=["other-ca", "same-ca"]
)
async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
    monkeypatch: pytest.MonkeyPatch, ca_file: str | None, probed: bool
) -> None:
    monkeypatch.setattr(client_module, "AsyncGraphDatabase", MagicMock())
    guard = MagicMock(policy=TransportPolicy(ca_file=ca_file))
    client = Neo4jClient()
    await client.initialize("bolt+s://graph.example")
    await client.initialize("bolt+s://graph.example", transport_guard=guard)

    assert guard.admit.call_args.args[0].accepts_context is probed


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The peer speaks no Bolt: it records what a client sends after the handshake and closes."""

    async def _health(self, uri: str, guard: TransportGuard) -> tuple[str, bool]:
        client = Neo4jClient()
        config = Neo4jConfig(
            connection_timeout=timedelta(seconds=3),
            connection_acquisition_timeout=timedelta(seconds=3),
        )
        await client.initialize(
            uri, auth=("neo4j", "canary-31aa"), config=config, transport_guard=guard
        )

        try:
            return await client.health()

        finally:
            await client.close()

    @pytest.mark.parametrize("scheme", ["bolt+s", "neo4j+s"])
    async def test_the_policy_ca_verifies_a_good_peer(self, pki: Pki, scheme: str) -> None:
        with TlsPeer(mode="good", pki=pki, raw=True) as peer:
            _, ok = await self._health(
                f"{scheme}://localhost:{peer.port}", _enforcing(ca_file=pki.ca_file)
            )

        assert not ok
        assert bytes(peer.received).startswith(_BOLT_MAGIC)

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki, raw=True) as peer:
            _, ok = await self._health(
                f"bolt+s://localhost:{peer.port}", _enforcing(ca_file=pki.ca_file)
            )

        assert not ok
        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_fails_against_a_tls12_peer(self, pki: Pki) -> None:
        guard = _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        with TlsPeer(mode="tls12", pki=pki, raw=True) as peer:
            _, ok = await self._health(f"bolt+s://localhost:{peer.port}", guard)

        assert not ok
        assert bytes(peer.received) == b""

    async def test_verification_off_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="untrusted", pki=pki, raw=True) as peer:
            with pytest.raises(CoreException) as caught:
                await self._health(f"bolt+ssc://localhost:{peer.port}", _enforcing())

        assert caught.value.details["rules"] == [CHAIN_OFF, HOSTNAME_OFF]
        assert peer.accepts == 0

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki, raw=True) as peer:
            with pytest.raises(CoreException) as caught:
                await self._health(f"bolt://localhost:{peer.port}", _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
