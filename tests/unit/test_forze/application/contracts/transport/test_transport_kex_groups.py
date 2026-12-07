"""Hybrid groups against real handshakes: a context held to them, the probe on one, and what an
httpx client's own connections show. Needs a runtime that restricts groups (Python 3.15 with
OpenSSL 3.5); skipped on any other."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import httpx
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    EvidenceLevel,
    SuiteId,
    assess,
)
from forze.application.contracts.transport import (
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
    kex_capable,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze_http.kernel.client.client import HttpClient
from tests.support.tls_peer import Pki, TlsPeer, make_pki, wait_for_probes

# ----------------------- #

pytestmark = pytest.mark.skipif(
    not kex_capable(), reason="restricting TLS groups needs Python 3.15 with OpenSSL 3.5"
)

CANARY = b"canary-credential-5e1f"


def _evidence(*suites: str) -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger()
    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset(SuiteId(suite) for suite in suites or ("x25519mlkem768",)),
    )

    return TransportEvidence(
        ledger=ledger, policy=CryptoPolicy(name="app/1", requirements=(kex,), mode="report")
    ), ledger


def _leg(port: int) -> TransportLeg:
    return TransportLeg(
        target=f"test_pkg:{uuid4().hex[:8]}",
        kind="database",
        host="localhost",
        port=port,
        channel="tcp",
        encrypted=True,
        verifies_chain=True,
        verifies_hostname=True,
        min_tls=TlsFloor.TLS1_2,
        stack="python-ssl",
        policy_context=False,
        accepts_context=True,
    )


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _probed(pki: Pki, mode: Any, groups: str | None, *suites: str) -> tuple[Any, TlsPeer]:
    evidence, ledger = _evidence(*suites)

    with TlsPeer(mode=mode, pki=pki, groups=groups) as peer:
        leg = _leg(peer.port)
        evidence.admitted(leg, TransportPolicy(ca_file=pki.ca_file))
        wait_for_probes(evidence)

    record = ledger.current(leg.target, CryptoPurpose.TRANSPORT)
    assert record is not None

    return record, peer


# ....................... #


class TestAHeldContext:
    async def test_it_negotiates_a_hybrid_group(self, pki: Pki) -> None:
        context = TransportPolicy(ca_file=pki.ca_file).client_context(groups=("x25519mlkem768",))

        with TlsPeer(mode="good", pki=pki) as peer:
            async with httpx.AsyncClient(verify=context) as client:
                response = await client.get(peer.url)

        assert response.status_code == 200
        assert peer.negotiated == ["X25519MLKEM768"]

    async def test_it_never_settles_on_a_classical_group(self, pki: Pki) -> None:
        context = TransportPolicy(ca_file=pki.ca_file).client_context(groups=("x25519mlkem768",))

        with TlsPeer(mode="good", pki=pki, groups="X25519") as peer:
            async with httpx.AsyncClient(verify=context) as client:
                with pytest.raises(httpx.ConnectError):
                    await client.post(peer.url, content=CANARY)

        assert CANARY not in peer.received
        assert peer.negotiated == []


class TestTheProbe:
    def test_a_hybrid_peer_negotiates_but_report_mode_does_not_pass(self, pki: Pki) -> None:
        record, peer = _probed(pki, "good", "X25519MLKEM768")

        assert record.level is EvidenceLevel.NEGOTIATED
        assert record.negotiated_suite == "x25519mlkem768"
        assert (record.verification, record.limitations) == ("passed", {"not_enforced"})
        assert peer.received == b""

        policy = CryptoPolicy(
            name="app/1",
            requirements=(
                CryptoRequirement(
                    id="transport.kex",
                    purpose=CryptoPurpose.TRANSPORT,
                    permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
                ),
            ),
        )
        (finding,) = assess(policy, (record,), now=record.observed_at).findings

        assert finding.status == "unknown"

    def test_a_classical_only_peer_fails(self, pki: Pki) -> None:
        record, peer = _probed(pki, "good", "X25519")

        assert record.verification == "failed"
        assert peer.received == b""

    def test_a_tls12_peer_fails(self, pki: Pki) -> None:
        record, _ = _probed(pki, "tls12", None)

        assert record.verification == "failed"

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    def test_a_peer_that_does_not_verify_settles_nothing(self, pki: Pki, mode: Any) -> None:
        record, peer = _probed(pki, mode, None)

        assert (record.verification, record.limitations) == ("not_run", {"not_verified"})
        assert peer.received == b""

    def test_it_offers_only_the_groups_the_policy_permits(self, pki: Pki) -> None:
        record, peer = _probed(pki, "good", "X25519MLKEM768", "secp384r1mlkem1024")

        assert record.verification == "failed"
        assert peer.negotiated == []

    def test_a_group_a_default_peer_does_not_accept_fails(self, pki: Pki) -> None:
        record, peer = _probed(pki, "good", None, "secp384r1mlkem1024")

        assert record.verification == "failed"
        assert peer.negotiated == []

    def test_a_permitted_group_the_peer_shares_is_negotiated(self, pki: Pki) -> None:
        record, peer = _probed(pki, "good", "SecP384r1MLKEM1024", "secp384r1mlkem1024")

        assert peer.negotiated == ["SecP384r1MLKEM1024"]
        assert record.negotiated_suite == "secp384r1mlkem1024"


class TestAClientsOwnConnections:
    async def test_each_connection_reports_its_group_until_the_client_closes(
        self, pki: Pki
    ) -> None:
        evidence, ledger = _evidence()
        guard = TransportGuard(policy=TransportPolicy(ca_file=pki.ca_file), evidence=evidence)
        client = HttpClient()

        with TlsPeer(mode="good", pki=pki) as peer:
            await client.initialize(
                peer.url, transport_guard=guard, transport_target="test_pkg:http"
            )

            try:
                for _ in range(2):
                    await client.request("GET", "/")

                wait_for_probes(evidence)
                open_record = ledger.current("test_pkg:http", CryptoPurpose.TRANSPORT)

            finally:
                await client.close()

        closed_record = ledger.current("test_pkg:http", CryptoPurpose.TRANSPORT)

        assert open_record is not None and closed_record is not None
        # The probe, and the client's connections to its one origin.
        assert open_record.observed_suites == {SuiteId("x25519mlkem768"): 2}
        assert open_record.limitations == {"not_enforced"}
        assert closed_record.negotiated_suite == "x25519mlkem768"
        assert closed_record.observed_suites == {}
