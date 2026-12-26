"""An adopting strict guard skips an already-open service leg built on another CA anchor, and
admits a newly declared service on its own anchor."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
)
from forze.application.contracts.transport import (
    TransportEvidence,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.contracts.transport import guard as guard_module
from forze.application.contracts.transport import policy as policy_module
from forze.application.contracts.transport.kex import KexObservation
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.primitives import utcnow
from forze_http.kernel.client import HttpClient
from tests.support.tls_peer import make_pki


def _strict_guard(
    ca_file: str,
) -> tuple[TransportGuard, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger()
    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
    )
    evidence = TransportEvidence(
        ledger=ledger,
        policy=CryptoPolicy(
            name="app/1",
            requirements=(kex,),
            mode="enforce",
            evidence_ttl=timedelta(minutes=15),
        ),
        probe_timeout=5.0,
    )

    return (
        TransportGuard(
            policy=TransportPolicy(enforce=True, ca_file=ca_file),
            evidence=evidence,
            production=True,
        ),
        ledger,
    )


def _strict_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(guard_module, "kex_capable", lambda: True)
    monkeypatch.setattr(policy_module, "openssl_groups", lambda suites: "X25519MLKEM768")
    monkeypatch.setattr(policy_module, "hold", lambda context, suites: None)
    monkeypatch.setattr(evidence_module, "held_groups", lambda _: ("x25519mlkem768",))
    monkeypatch.setattr(
        evidence_module,
        "_probe_within",
        lambda *args, **kwargs: KexObservation(
            verification="passed",
            negotiated="x25519mlkem768",
            observed_at=utcnow(),
        ),
    )


async def test_an_adopting_strict_guard_skips_an_established_leg_on_another_anchor(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    _strict_probe(monkeypatch)
    first_guard, first_ledger = _strict_guard(first_pki.ca_file)
    second_guard, second_ledger = _strict_guard(second_pki.ca_file)
    client = HttpClient()
    await client.initialize()

    try:
        client.admit_service(
            "https://first.example/a",
            target="http_service:a",
            transport_guard=first_guard,
        )

        first = first_ledger.current("http_service:a", CryptoPurpose.TRANSPORT)
        assert first is not None and first.verification == "passed"

        client.admit_service(
            "https://second.example/b",
            target="http_service:b",
            transport_guard=second_guard,
        )

        second = second_ledger.current("http_service:b", CryptoPurpose.TRANSPORT)
        assert second is not None and second.verification == "passed"

    finally:
        await client.close()
