"""Generation-scoped rollback identity and ownership probes (P1-P6)."""

from __future__ import annotations

import threading
from datetime import timedelta
from unittest.mock import MagicMock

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
from forze.application.contracts.transport import evidence as evidence_module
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


def _leg(target: str = TARGET) -> TransportLeg:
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


def _sources(evidence: TransportEvidence, target: str = TARGET) -> dict[tuple[object, ...], object]:
    state = evidence._targets.get(target)
    return {} if state is None else dict(state.sources)


def _hybrid_tls() -> MagicMock:
    return MagicMock(
        version=lambda: "TLSv1.3",
        session_reused=False,
        group=lambda: "X25519MLKEM768",
    )


def test_p1_nested_double_restore_keeps_the_outer_original_facts() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.forget("base")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")

        try:
            with evidence.transaction():
                evidence.admitted(_leg(), TransportPolicy(), owner="mid")

                try:
                    with evidence.transaction():
                        evidence.forget("tenant-1")
                        evidence.forget("mid")
                        raise RuntimeError("inner")

                except RuntimeError:
                    pass

                evidence.forget("tenant-1")
                evidence.forget("mid")
                raise RuntimeError("middle")

        except RuntimeError:
            pass

        raise RuntimeError("outer")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert list(_sources(evidence)) == [("base", "leg", ("db.internal.example", 5432))]


def test_an_outer_rollback_keeps_an_inner_restored_recreated_target_s_facts() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    evidence.admitted(_leg(), TransportPolicy(), owner="base")
    recreated = threading.Event()

    def recreate() -> None:
        evidence.forget("base")
        evidence.forget("outer-added")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="inner")
        recreated.set()

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), owner="outer-added")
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


def test_p2_foreign_recreated_facts_and_sources_are_kept() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    done = threading.Event()

    def recreate() -> None:
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="foreign")
        done.set()

    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.forget("base")
        worker = threading.Thread(target=recreate)
        worker.start()
        assert done.wait(2), "the foreign recreate did not finish during the transaction"
        worker.join(timeout=2)
        assert not worker.is_alive()
        raise RuntimeError("outer")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "rustls",
        True,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("foreign", "leg")]


def test_p2b_foreign_recreated_overflow_is_kept() -> None:
    evidence = _evidence()
    tls = _hybrid_tls()
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    for port in range(evidence_module.MAX_ORIGINS - 1):
        evidence.observe(TARGET, "seed", ("h", port), tls)

    extra = attrs.evolve(_leg(), host="new.example", port=443)
    done = threading.Event()

    def recreate() -> None:
        evidence.forget("base")
        evidence.forget("seed")
        evidence.admitted(_leg(), TransportPolicy(), owner="foreign")

        for port in range(evidence_module.MAX_ORIGINS):
            evidence.observe(TARGET, "fseed", ("f", port), tls)

        done.set()

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(extra, TransportPolicy(), owner="extra")
        assert evidence._targets[TARGET].overflow is True
        worker = threading.Thread(target=recreate)
        worker.start()
        assert done.wait(5), "the foreign overflow did not finish during the transaction"
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert evidence._targets[TARGET].overflow is True
        raise RuntimeError("outer")

    assert evidence._targets[TARGET].overflow is True


def test_p3_cr_live_object_path_outer_keeps_successor_facts() -> None:
    evidence = _evidence()
    successor_leg = attrs.evolve(_leg(), stack="rustls")
    inner_leg = attrs.evolve(_leg(), stack="openssl")
    done = threading.Event()

    def replace() -> None:
        evidence.forget("base")
        evidence.forget("outer-added")
        evidence.admitted(successor_leg, TransportPolicy(), tenant="successor")
        done.set()

    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), owner="outer-added")
        worker = threading.Thread(target=replace)
        worker.start()
        assert done.wait(2), "the foreign replacement did not finish during the transaction"
        worker.join(timeout=2)
        assert not worker.is_alive()

        try:
            with evidence.transaction():
                evidence.forget("successor")
                evidence.admitted(inner_leg, TransportPolicy(), tenant="inner")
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
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("successor", "leg")]


def test_p4_inner_commit_after_concurrent_replacement_restores_preimage() -> None:
    evidence = _evidence()
    foreign_leg = attrs.evolve(_leg(), stack="foreign-ssl")
    inner_leg = attrs.evolve(_leg(), stack="inner-ssl")
    done = threading.Event()

    def replace() -> None:
        evidence.forget("base")
        evidence.forget("outer-added")
        evidence.admitted(foreign_leg, TransportPolicy(), tenant="foreign")
        done.set()

    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), owner="outer-added")
        worker = threading.Thread(target=replace)
        worker.start()
        assert done.wait(2), "the foreign replacement did not finish during the transaction"
        worker.join(timeout=2)
        assert not worker.is_alive()

        with evidence.transaction():
            evidence.forget("foreign")
            evidence.admitted(inner_leg, TransportPolicy(), tenant="inner")

        raise RuntimeError("outer")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "foreign-ssl",
        True,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("foreign", "leg")]


def test_p5_outer_direct_replace_after_concurrent_replacement_restores_preimage() -> None:
    evidence = _evidence()
    foreign_leg = attrs.evolve(_leg(), stack="foreign-ssl")
    own_leg = attrs.evolve(_leg(), stack="own-ssl")
    done = threading.Event()

    def replace() -> None:
        evidence.forget("base")
        evidence.forget("outer-added")
        evidence.admitted(foreign_leg, TransportPolicy(), tenant="foreign")
        done.set()

    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), owner="outer-added")
        worker = threading.Thread(target=replace)
        worker.start()
        assert done.wait(2), "the foreign replacement did not finish during the transaction"
        worker.join(timeout=2)
        assert not worker.is_alive()
        evidence.forget("foreign")
        evidence.admitted(own_leg, TransportPolicy(), tenant="own")
        raise RuntimeError("outer")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "foreign-ssl",
        True,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("foreign", "leg")]


def test_p6_rollback_drops_an_empty_target() -> None:
    evidence = _evidence()
    entered = threading.Event()
    proceed = threading.Event()
    errors: list[BaseException] = []

    def create_and_roll_back() -> None:
        try:
            with evidence.transaction():
                evidence.admitted(_leg(), TransportPolicy(), owner="first")
                entered.set()
                assert proceed.wait(5)
                raise RuntimeError("first")

        except BaseException as error:
            errors.append(error)

    worker = threading.Thread(target=create_and_roll_back)
    worker.start()
    assert entered.wait(5)

    with pytest.raises(RuntimeError, match="second"), evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), owner="second")
        proceed.set()
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert [str(error) for error in errors] == ["first"]
        raise RuntimeError("second")

    assert TARGET not in evidence._targets
