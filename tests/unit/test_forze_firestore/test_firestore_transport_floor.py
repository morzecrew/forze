"""Firestore legs: the facts read from ``FIRESTORE_EMULATOR_HOST``, and where they are admitted
(no I/O)."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest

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
from forze_firestore.execution.lifecycle import firestore_lifecycle_step
from forze_firestore.kernel import transport
from forze_firestore.kernel.client import FirestoreClient, RoutedFirestoreClient
from forze_firestore.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)


@pytest.fixture(autouse=True)
def _no_emulator(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FIRESTORE_EMULATOR_HOST", raising=False)


@pytest.fixture
def sdk(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    built = MagicMock()
    monkeypatch.setattr(client_module, "AsyncClient", built)

    return built


def _facts(emulator_host: str | None) -> tuple[Any, ...]:
    derived = transport.leg(emulator_host, target="t")

    return (
        derived.host,
        derived.port,
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
        derived.stack,
        derived.accepts_context,
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("emulator_host", "facts", "rules"),
        [
            (
                None,
                (
                    "firestore.googleapis.com",
                    443,
                    "tcp",
                    True,
                    True,
                    True,
                    TlsFloor.TLS1_2,
                    "grpc-core",
                    False,
                ),
                (),
            ),
            (
                "localhost:8080",
                ("localhost", 8080, "loopback", False, None, None, None, "grpc-core", False),
                (),
            ),
            (
                "[::1]:8080",
                ("::1", 8080, "loopback", False, None, None, None, "grpc-core", False),
                (),
            ),
            (
                "firestore-emulator.example:8080",
                (
                    "firestore-emulator.example",
                    8080,
                    "tcp",
                    False,
                    None,
                    None,
                    None,
                    "grpc-core",
                    False,
                ),
                (PLAINTEXT,),
            ),
        ],
    )
    def test_facts_and_findings(
        self, emulator_host: str | None, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(emulator_host) == facts
        assert TransportGuard().findings(transport.leg(emulator_host, target="t")) == rules

    def test_a_tls13_floor_is_below_what_grpc_can_be_told(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3, ca_file="/etc/ca.pem")
        derived = transport.leg(None, target="t")

        assert not derived.policy_context
        assert TransportGuard(policy=policy).findings(derived) == (FLOOR_BELOW,)

    def test_an_emulator_host_that_does_not_parse_is_still_plaintext(self) -> None:
        # Whatever it names, the SDK opens an insecure channel to it.
        derived = transport.leg("[broken", target="t")

        assert (derived.host, derived.port) == (None, None)
        assert TransportGuard().findings(derived) == (PLAINTEXT,)


class TestWhereItIsAdmitted:
    async def test_a_refused_client_builds_no_sdk_client(
        self, sdk: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", "firestore-emulator.example:8080")

        with pytest.raises(CoreException) as caught:
            await FirestoreClient(allow_insecure_emulator=True).initialize(
                project_id="p", transport_guard=_ENFORCING
            )

        assert caught.value.details == {
            "target": "forze_firestore:FirestoreClient",
            "rules": [PLAINTEXT],
        }
        sdk.assert_not_called()

    async def test_the_service_leg_is_admitted(self, sdk: MagicMock) -> None:
        guard = MagicMock(policy=TransportPolicy())

        await FirestoreClient().initialize(project_id="p", transport_guard=guard)

        admitted = guard.admit.call_args.args[0]
        assert (admitted.target, admitted.host, admitted.encrypted) == (
            "forze_firestore:FirestoreClient",
            "firestore.googleapis.com",
            True,
        )
        sdk.assert_called_once()

    async def test_the_step_judges_under_its_own_name(
        self, sdk: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", "localhost:8080")
        step = firestore_lifecycle_step("documents", project_id="p")
        client = FirestoreClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details == {
            "target": "forze_firestore:documents",
            "rules": [LOCAL_UNDECLARED],
        }

    def test_a_tenant_leg_is_read_as_its_client_reads_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        routed = RoutedFirestoreClient(
            secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None
        )

        derived = routed.transport_leg(MagicMock())

        assert derived.target == "forze_firestore:RoutedFirestoreClient"
        assert derived.host == "firestore.googleapis.com"
        monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", "localhost:8080")
        assert routed.transport_leg(MagicMock()).channel == "loopback"


async def test_a_later_guard_judges_an_open_client_s_leg(
    sdk: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", "localhost:8080")
    client = FirestoreClient()
    await client.initialize(project_id="p")

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            project_id="p", transport_guard=_ENFORCING, transport_target="forze_firestore:g"
        )

    assert caught.value.details == {"target": "forze_firestore:g", "rules": [LOCAL_UNDECLARED]}
    assert sdk.call_count == 1


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


class TestRealPeers:
    """The SDK's own gRPC channel against a loopback emulator host. Its TLS leg cannot be pointed
    at a test peer: the service endpoint is fixed, and an emulator host is always plaintext."""

    async def test_an_unjudged_emulator_host_is_where_the_sdk_connects(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode="plaintext", pki=pki, raw=True) as peer:
            monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", f"127.0.0.1:{peer.port}")
            client = FirestoreClient()
            await client.initialize(project_id="p")

            try:
                await asyncio.wait_for(client.health(), timeout=2)

            except TimeoutError:
                pass

            finally:
                await client.close()

        assert peer.accepts >= 1
        assert bytes(peer.received).startswith(b"PRI * HTTP/2.0")

    async def test_a_plaintext_emulator_is_refused_before_it_accepts(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode="plaintext", pki=pki, raw=True) as peer:
            monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", f"127.0.0.1:{peer.port}")

            with pytest.raises(CoreException) as caught:
                await FirestoreClient().initialize(project_id="p", transport_guard=_ENFORCING)

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
