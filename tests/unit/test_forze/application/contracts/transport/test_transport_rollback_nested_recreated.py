"""A nested rollback restores a recreated target without an outer rollback overwriting its facts."""

from __future__ import annotations

import threading
from datetime import timedelta

import attrs
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
    SuiteId,
)
from forze.application.contracts.transport import (
    TlsFloor,
    TransportEvidence,
    TransportLeg,
    TransportPolicy,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger

TTL = timedelta(minutes=15)
KEX = CryptoRequirement(
    id="transport.kex",
    purpose=CryptoPurpose.TRANSPORT,
    permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
)
TARGET = "forze_meilisearch:recreated"


def _evidence() -> TransportEvidence:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="report", evidence_ttl=TTL)

    return TransportEvidence(ledger=ledger, policy=policy)


def _leg(target: str) -> TransportLeg:
    return TransportLeg(
        target=target,
        kind="database",
        host="db.internal.example",
        port=5432,
        channel="tcp",
        encrypted=True,
        verifies_chain=True,
        verifies_hostname=True,
        min_tls=TlsFloor.TLS1_2,
        stack="python-ssl",
        policy_context=False,
        accepts_context=False,
    )


def test_an_outer_rollback_keeps_an_inner_restored_recreated_target_s_facts() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(TARGET), stack="rustls")
    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="base")
    recreated = threading.Event()

    def recreate() -> None:
        evidence.forget("base")
        evidence.forget("outer-added")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="inner")
        recreated.set()

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="outer-added")
        worker = threading.Thread(target=recreate)
        worker.start()
        assert recreated.wait(2), "the concurrent recreate did not finish during the transaction"
        worker.join(timeout=2)
        assert not worker.is_alive()

        try:
            with evidence.transaction():
                evidence.forget("inner")
                raise RuntimeError("inner")
        except RuntimeError:
            pass

        raise RuntimeError("outer")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "rustls",
        True,
    )
    assert [key[0] for key in restored.sources if key[1] == "leg"] == ["inner"]
