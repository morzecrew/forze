"""A strict leg whose driver does not anchor its handshake to the guard's context is refused,
even where a fresh pass is already held on another admission of the same origin."""

from __future__ import annotations

import ssl
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import attrs
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
)
from forze.application.contracts.transport import (
    KEX_UNMET,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
    building_tenant_client,
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.contracts.transport.kex import KexObservation
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_http.kernel.client import HttpClient
from tests.support.tls_peer import make_pki

# ....................... #


def _guard() -> tuple[TransportGuard, InMemoryCryptoEvidenceLedger]:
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
    return TransportGuard(
        policy=TransportPolicy(enforce=True),
        evidence=evidence,
        production=True,
    ), ledger


def _leg(**facts: Any) -> TransportLeg:
    return TransportLeg(
        **{
            "target": f"test_pkg:{uuid4().hex[:8]}",
            "kind": "database",
            "host": "localhost",
            "port": 443,
            "channel": "tcp",
            "encrypted": True,
            "verifies_chain": True,
            "verifies_hostname": True,
            "min_tls": TlsFloor.TLS1_3,
            "stack": "python-ssl",
            "policy_context": True,
            "accepts_context": True,
            **facts,
        }
    )


# ....................... #


def test_a_strict_leg_without_context_anchoring_is_refused_despite_a_fresh_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guard, ledger = _guard()
    leg = _leg()
    context = ssl.create_default_context()

    # A runtime that cannot hold groups still reaches the fresh-pass shortcut: the held context
    # and the passing probe stand in for the hybrid handshake a capable runtime would make.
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

    guard.admit(leg, context=context)

    unanchored = attrs.evolve(leg, accepts_context=False)

    with pytest.raises(CoreException) as caught:
        guard.admit(unanchored, context=context)

    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details == {"target": leg.target, "rules": [KEX_UNMET]}
    record = ledger.current(leg.target, CryptoPurpose.TRANSPORT)
    assert record is not None
    assert record.limitations == {"unobservable"}


def test_a_tenant_pool_leg_is_settled_by_its_own_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guard, ledger = _guard()
    leg = _leg(accepts_context=False)
    source = object()
    context = ssl.create_default_context()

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

    guard.admit(leg, tenant=source)

    with building_tenant_client(source):
        guard.admit(leg, context=context, owner=object())

    guard.admit(leg, tenant=source)

    record = ledger.current(leg.target, CryptoPurpose.TRANSPORT)
    assert record is not None
    assert record.verification == "passed"
    assert record.limitations == frozenset()


def _strict_guards(
    ca_a: str, ca_b: str
) -> tuple[TransportGuard, TransportGuard, InMemoryCryptoEvidenceLedger]:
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
            policy=TransportPolicy(enforce=True, ca_file=ca_a),
            evidence=evidence,
            production=True,
        ),
        TransportGuard(
            policy=TransportPolicy(enforce=True, ca_file=ca_b),
            evidence=evidence,
            production=True,
        ),
        ledger,
    )


def _strict_probe(monkeypatch: pytest.MonkeyPatch) -> None:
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


async def test_an_http_guard_swap_to_another_ca_file_is_not_anchored(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    _strict_probe(monkeypatch)
    guard, replacement, ledger = _strict_guards(first_pki.ca_file, second_pki.ca_file)
    client = HttpClient()
    await client.initialize(
        "https://search.example", transport_guard=guard, transport_target="forze_http:anchored"
    )

    try:
        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "https://search.example",
                transport_guard=replacement,
                transport_target="forze_http:anchored",
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {
            "target": "forze_http:anchored",
            "rules": [KEX_UNMET],
        }
        assert ledger.current("forze_http:anchored", CryptoPurpose.TRANSPORT) is not None

    finally:
        await client.close()


async def test_an_http_guard_swap_to_the_opening_ca_file_stays_anchored(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pki = make_pki(tmp_path)
    _strict_probe(monkeypatch)
    guard, replacement, ledger = _strict_guards(pki.ca_file, pki.ca_file)
    client = HttpClient()
    await client.initialize(
        "https://search.example", transport_guard=guard, transport_target="forze_http:anchored"
    )

    try:
        await client.initialize(
            "https://search.example",
            transport_guard=replacement,
            transport_target="forze_http:anchored",
        )

        record = ledger.current("forze_http:anchored", CryptoPurpose.TRANSPORT)
        assert record is not None
        assert record.verification == "passed"

    finally:
        await client.close()
