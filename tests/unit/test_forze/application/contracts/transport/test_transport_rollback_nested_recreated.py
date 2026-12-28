"""Generation-scoped rollback identity and ownership probes (P1-P19)."""

from __future__ import annotations

import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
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
from forze.base.primitives import FrozenTimeSource, bind_time_source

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


def _chain_length(record: evidence_module._JournalRecord | None) -> int:
    length = 0

    while record is not None:
        length += 1
        record = record.prev

    return length


def _chain_values(record: evidence_module._JournalRecord | None) -> list[object]:
    values: list[object] = []

    while record is not None:
        values.append(record.value)
        record = record.prev

    return values


def _hybrid_tls() -> MagicMock:
    return MagicMock(
        version=lambda: "TLSv1.3",
        session_reused=False,
        group=lambda: "X25519MLKEM768",
    )


def _start_blocked_transaction(
    evidence: TransportEvidence,
    action: Callable[[], None],
    *,
    message: str,
) -> tuple[
    threading.Thread, threading.Event, threading.Event, threading.Event, list[BaseException]
]:
    entered = threading.Event()
    release = threading.Event()
    done = threading.Event()
    errors: list[BaseException] = []

    def run() -> None:
        try:
            with evidence.transaction():
                action()
                entered.set()
                assert release.wait(5), "the test did not release the transaction"
                raise RuntimeError(message)

        except BaseException as error:
            errors.append(error)

        finally:
            done.set()

    worker = threading.Thread(target=run)
    worker.start()
    return worker, entered, release, done, errors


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


def test_p7_post_replacement_writes_in_same_transaction_restore_new_preimages() -> None:
    origin = ("db.internal.example", 5432)
    tls = _hybrid_tls()
    t0 = datetime(2026, 1, 1, tzinfo=UTC)
    t1 = t0 + timedelta(minutes=1)
    t2 = t0 + timedelta(minutes=2)
    t3 = t0 + timedelta(minutes=3)
    foreign_leg = attrs.evolve(_leg(), stack="rustls")

    # _put_source: restoring G1's source onto Gf would leave a dead connection.
    evidence = _evidence()
    with bind_time_source(FrozenTimeSource(t0)):
        evidence.admitted(_leg(), TransportPolicy(), owner="base")
        evidence.observe(TARGET, "client", origin, tls, at=t0)
    replaced = threading.Event()

    def replace_for_put() -> None:
        with bind_time_source(FrozenTimeSource(t2)):
            evidence.forget("base")
            evidence.forget("client")
            evidence.admitted(foreign_leg, TransportPolicy(), tenant="foreign")
        replaced.set()

    with pytest.raises(RuntimeError, match="p7"), evidence.transaction():
        with bind_time_source(FrozenTimeSource(t1)):
            evidence.observe(TARGET, "client", origin, tls, at=t1)
        worker = threading.Thread(target=replace_for_put)
        worker.start()
        assert replaced.wait(2), "the foreign replacement did not finish for _put_source"
        worker.join(timeout=2)
        assert not worker.is_alive()
        with bind_time_source(FrozenTimeSource(t2)):
            evidence.observe(TARGET, "client", origin, tls, at=t2)
        raise RuntimeError("p7")

    assert [key[:2] for key in _sources(evidence)] == [("foreign", "leg")]

    # _pop_source: restoring G1's source after popping Gf's would swap in a dead source.
    evidence = _evidence()
    with bind_time_source(FrozenTimeSource(t0)):
        evidence.admitted(_leg(), TransportPolicy(), owner="base")
        evidence.observe(TARGET, "client", origin, tls, at=t0)
    key = next(key for key in _sources(evidence) if key[:2] == ("client", "connection"))
    replaced = threading.Event()
    foreign_sources: list[object] = []

    def replace_for_pop() -> None:
        with bind_time_source(FrozenTimeSource(t2)):
            evidence.forget("base")
            evidence.admitted(foreign_leg, TransportPolicy(), tenant="foreign")
            evidence.observe(TARGET, "client", origin, tls, at=t2)
            foreign_sources.append(_sources(evidence)[key])
        replaced.set()

    with pytest.raises(RuntimeError, match="p7"), evidence.transaction():
        evidence.forget("client")
        worker = threading.Thread(target=replace_for_pop)
        worker.start()
        assert replaced.wait(2), "the foreign replacement did not finish for _pop_source"
        worker.join(timeout=2)
        assert not worker.is_alive()
        evidence.forget("client")
        raise RuntimeError("p7")

    assert key in _sources(evidence)
    assert _sources(evidence)[key] is foreign_sources[0]

    # _journal_field: restoring G1's lapse time onto Gf would rewind Gf's clock.
    evidence = _evidence()
    with bind_time_source(FrozenTimeSource(t0)):
        evidence.admitted(_leg(), TransportPolicy(), owner="base")
    replaced = threading.Event()

    def replace_for_field() -> None:
        with bind_time_source(FrozenTimeSource(t2)):
            evidence.forget("base")
            evidence.forget("client")
            evidence.admitted(foreign_leg, TransportPolicy(), tenant="foreign")
        replaced.set()

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        try:
            with evidence.transaction():
                with bind_time_source(FrozenTimeSource(t1)):
                    evidence.observe(TARGET, "client", origin, tls, at=t1)
                worker = threading.Thread(target=replace_for_field)
                worker.start()
                assert replaced.wait(2), "the foreign replacement did not finish for _journal_field"
                worker.join(timeout=2)
                assert not worker.is_alive()
                with bind_time_source(FrozenTimeSource(t3)):
                    evidence.observe(TARGET, "client", origin, tls, at=t3)
                raise RuntimeError("inner")

        except RuntimeError as error:
            assert str(error) == "inner"
            assert evidence._targets[TARGET].lapses_at == t2 + TTL
            assert [key[:2] for key in _sources(evidence)] == [("foreign", "leg")]

        raise RuntimeError("outer")

    # _journal_target: restoring G1's absent pre-image would delete Gf on rollback.
    evidence = _evidence()
    replaced = threading.Event()

    def replace_for_target() -> None:
        with bind_time_source(FrozenTimeSource(t2)):
            evidence.forget("txn")
            evidence.admitted(foreign_leg, TransportPolicy(), tenant="foreign")
        replaced.set()

    with pytest.raises(RuntimeError, match="p7"), evidence.transaction():
        with bind_time_source(FrozenTimeSource(t1)):
            evidence.admitted(_leg(), TransportPolicy(), owner="txn")
        worker = threading.Thread(target=replace_for_target)
        worker.start()
        assert replaced.wait(2), "the foreign replacement did not finish for _journal_target"
        worker.join(timeout=2)
        assert not worker.is_alive()
        with bind_time_source(FrozenTimeSource(t3)):
            evidence.forget("foreign")
        raise RuntimeError("p7")

    restored = evidence._targets.get(TARGET)
    assert restored is not None
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "rustls",
        True,
    )
    assert [key[:2] for key in _sources(evidence)] == [("foreign", "leg")]


def test_p8_a_source_admitted_after_replacement_still_rolls_back_when_restored() -> None:
    evidence = _evidence()
    evidence.admitted(_leg(), TransportPolicy(), owner="original")
    admitted = threading.Event()
    proceed = threading.Event()
    errors: list[BaseException] = []

    def second() -> None:
        try:
            with evidence.transaction():
                evidence.admitted(_leg(), TransportPolicy(), owner="second")
                admitted.set()
                assert proceed.wait(5)
                raise RuntimeError("second")

        except BaseException as error:
            errors.append(error)

    with pytest.raises(RuntimeError, match="first"), evidence.transaction():
        evidence.forget("original")
        evidence.admitted(_leg(), TransportPolicy(), owner="first")
        worker = threading.Thread(target=second)
        worker.start()
        assert admitted.wait(5), "the second admission did not finish during the first transaction"
        raise RuntimeError("first")

    proceed.set()
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["second"]
    assert [key[0] for key in _sources(evidence)] == ["original"]


def test_p9_a_concurrent_field_write_survives_target_restoration() -> None:
    evidence = _evidence()
    evidence.admitted(_leg(), TransportPolicy(), owner="original")
    filled = threading.Event()

    def fill() -> None:
        tls = _hybrid_tls()
        observed_at = datetime.now(UTC) - timedelta(minutes=5)

        for port in range(evidence_module.MAX_ORIGINS):
            evidence.observe(TARGET, "filler", ("f", port), tls, at=observed_at)

        filled.set()

    with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
        evidence.forget("original")
        evidence.admitted(_leg(), TransportPolicy(), owner="first")
        worker = threading.Thread(target=fill)
        worker.start()
        assert filled.wait(5), "the concurrent field writer did not finish"
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert evidence._targets[TARGET].overflow is True
        raise RuntimeError("rollback")

    assert evidence._targets[TARGET].overflow is True


def test_p10_rollback_does_not_resurrect_a_dead_generation_source() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    foreign_leg = attrs.evolve(_leg(), stack="foreign-ssl")
    replaced = threading.Event()

    def replace() -> None:
        evidence.forget("tenant-1")
        evidence.admitted(foreign_leg, TransportPolicy(), tenant="foreign")
        replaced.set()

    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
        evidence.forget("base")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")
        worker = threading.Thread(target=replace)
        worker.start()
        assert replaced.wait(2), "the foreign replacement did not finish during the transaction"
        worker.join(timeout=2)
        assert not worker.is_alive()
        evidence.forget("foreign")
        raise RuntimeError("rollback")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "foreign-ssl",
        True,
    )
    assert [key[:2] for key in _sources(evidence)] == [("foreign", "leg")]


def test_p11_rollback_removes_an_aborted_overwrite_from_a_restored_generation() -> None:
    evidence = _evidence()
    t1 = datetime(2026, 1, 1, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=1)
    tls = _hybrid_tls()
    origin = ("db.internal.example", 5432)
    replacement_leg = attrs.evolve(_leg(), stack="rustls")
    overwritten = threading.Event()
    proceed = threading.Event()
    errors: list[BaseException] = []

    def overwrite() -> None:
        try:
            with evidence.transaction():
                with bind_time_source(FrozenTimeSource(t2)):
                    evidence.observe(TARGET, "client", origin, tls, at=t2)
                overwritten.set()
                assert proceed.wait(5)
                raise RuntimeError("overwriter")

        except BaseException as error:
            errors.append(error)

    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.forget("base")
        evidence.admitted(replacement_leg, TransportPolicy(), tenant="replacement")
        with bind_time_source(FrozenTimeSource(t1)):
            evidence.observe(TARGET, "client", origin, tls, at=t1)
        worker = threading.Thread(target=overwrite)
        worker.start()
        assert overwritten.wait(2), "the concurrent overwrite did not finish"
        raise RuntimeError("outer")

    proceed.set()
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["overwriter"]
    assert [key[:2] for key in _sources(evidence)] == [("base", "leg")]


def test_p12_own_recreated_source_key_keeps_original_preimage() -> None:
    evidence = _evidence()
    origin = ("db.internal.example", 5432)
    replacement_leg = attrs.evolve(_leg(), stack="rustls")
    evidence.admitted(_leg(), TransportPolicy(), owner="base")
    key = ("base", "leg", origin)
    original = evidence._targets[TARGET].sources[key]

    with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
        evidence.forget("base")
        evidence.admitted(replacement_leg, TransportPolicy(), owner="base")
        raise RuntimeError("rollback")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert restored.sources[key] is original


def test_p13_forgetting_a_committed_tenant_source_keeps_tenant_facts() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    def replace() -> None:
        evidence.forget("base")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")

    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, replace, message="t1"
    )
    assert entered.wait(5)

    with evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), tenant="committed")

    with pytest.raises(RuntimeError, match="t2"), evidence.transaction():
        evidence.forget("committed")
        release.set()
        assert done.wait(5)
        raise RuntimeError("t2")

    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["t1"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "rustls",
        True,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("committed", "leg")]


def test_p14_overwriting_a_committed_observation_restores_it_under_the_pinned_generation() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    origin = ("db.internal.example", 5432)
    tls = _hybrid_tls()
    t1 = datetime(2026, 1, 1, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=1)
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    def replace() -> None:
        evidence.forget("base")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")

    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, replace, message="t1"
    )
    assert entered.wait(5)

    with bind_time_source(FrozenTimeSource(t1)):
        evidence.observe(TARGET, "client", origin, tls, at=t1)

    key = next(key for key in _sources(evidence) if key[:2] == ("client", "connection"))
    committed = _sources(evidence)[key]

    with pytest.raises(RuntimeError, match="t2"), evidence.transaction():
        with bind_time_source(FrozenTimeSource(t2)):
            evidence.observe(TARGET, "client", origin, tls, at=t2)
        release.set()
        assert done.wait(5)
        raise RuntimeError("t2")

    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["t1"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "rustls",
        True,
    )
    assert restored.sources[key] is committed


def test_p15_overflow_after_generation_restore_returns_to_the_restored_base() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    def replace() -> None:
        evidence.forget("base")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")

    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, replace, message="t1"
    )
    assert entered.wait(5)

    with pytest.raises(RuntimeError, match="t2"), evidence.transaction():
        tls = _hybrid_tls()
        observed_at = datetime.now(UTC) - timedelta(minutes=5)

        for port in range(evidence_module.MAX_ORIGINS):
            evidence.observe(TARGET, "filler", ("f", port), tls, at=observed_at)

        assert evidence._targets[TARGET].overflow is True
        release.set()
        assert done.wait(5)
        raise RuntimeError("t2")

    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["t1"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert restored.overflow is False
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("base", "leg")]


def test_p16_rolling_back_a_target_chain_does_not_resurrect_an_intermediate_generation() -> None:
    evidence = _evidence()
    first_leg = attrs.evolve(_leg(), stack="rustls")
    second_leg = attrs.evolve(_leg(), stack="openssl")
    evidence.admitted(_leg(), TransportPolicy(), owner="base")
    base_key = next(iter(_sources(evidence)))
    base_source = _sources(evidence)[base_key]

    def replace_first() -> None:
        evidence.forget("base")
        evidence.admitted(first_leg, TransportPolicy(), tenant="tenant-1")

    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, replace_first, message="t1"
    )
    assert entered.wait(5)

    with pytest.raises(RuntimeError, match="t2"), evidence.transaction():
        evidence.forget("tenant-1")
        evidence.admitted(second_leg, TransportPolicy(), tenant="tenant-2")
        release.set()
        assert done.wait(5)
        raise RuntimeError("t2")

    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["t1"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert restored.sources == {base_key: base_source}


def test_p17_a_committed_source_pins_its_tenant_facts_against_generation_rollback() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    def replace() -> None:
        evidence.forget("base")
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")

    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, replace, message="t1"
    )
    assert entered.wait(5)

    with evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), tenant="committed")

    release.set()
    assert done.wait(5)
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["t1"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "rustls",
        True,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("committed", "leg")]


def test_p18_a_masked_committed_source_is_restored_after_generation_keeps_same_generation() -> None:
    evidence = _evidence()
    evidence.admitted(_leg(), TransportPolicy(), owner="base")
    evidence.admitted(_leg(), TransportPolicy(), owner="C")
    key = ("C", "leg", ("db.internal.example", 5432))
    original = _sources(evidence)[key]

    def forget_c() -> None:
        evidence.forget("C")

    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, forget_c, message="t1"
    )
    assert entered.wait(5)

    with pytest.raises(RuntimeError, match="t2"), evidence.transaction():
        evidence.admitted(_leg(), TransportPolicy(), owner="C")
        release.set()
        assert done.wait(5)
        raise RuntimeError("t2")

    worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["t1"]
    assert _sources(evidence)[key] is original


def test_p19_settled_committed_journal_chains_collapse_to_the_live_record() -> None:
    evidence = _evidence()
    tls = _hybrid_tls()
    origin = ("db.internal.example", 5432)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    writes = 128

    for index in range(writes):
        evidence.admitted(_leg(), TransportPolicy(), owner="base")

        with bind_time_source(FrozenTimeSource(start + timedelta(seconds=index))):
            evidence.observe(TARGET, "base", origin, tls, at=start + timedelta(seconds=index))

        if index < writes - 1:
            evidence.forget("base")

    journal = evidence._journals[TARGET]
    target = evidence._targets[TARGET]

    assert _chain_length(journal.facts) == 1
    assert "lapses_at" in journal.fields
    assert all(_chain_length(tail) == 1 for tail in journal.fields.values())
    assert all(_chain_length(tail) == 1 for tail in journal.sources.values())
    assert {
        id(value)
        for tail in journal.sources.values()
        for value in _chain_values(tail)
        if isinstance(value, evidence_module._Source)
    } == {id(source) for source in target.sources.values()}


def test_p20_overlapping_failed_transactions_keep_the_outside_tenant_leg() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    other_leg = attrs.evolve(_leg(), stack="openssl")

    a_begin = threading.Event()
    go_forget = threading.Event()
    a_forgot = threading.Event()
    go_fail = threading.Event()
    a_done = threading.Event()
    errors: list[BaseException] = []

    def run_a() -> None:
        try:
            with evidence.transaction():
                a_begin.set()
                assert go_forget.wait(5)
                evidence.forget("x")
                a_forgot.set()
                assert go_fail.wait(5)
                raise RuntimeError("a")

        except BaseException as error:
            errors.append(error)

        finally:
            a_done.set()

    worker = threading.Thread(target=run_a)
    worker.start()

    try:
        assert a_begin.wait(5)
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="x")
        with pytest.raises(RuntimeError, match="b"), evidence.transaction():
            go_forget.set()
            assert a_forgot.wait(5)
            evidence.admitted(other_leg, TransportPolicy(), tenant="y")
            go_fail.set()
            assert a_done.wait(5)
            raise RuntimeError("b")

    finally:
        go_fail.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["a"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.TENANT_STORAGE,
        "rustls",
        True,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("x", "leg")]
    assert evidence.ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None


def test_p21_failed_transaction_while_another_client_closes_keeps_the_observation() -> None:
    evidence = _evidence()
    tls = _hybrid_tls()
    origin = ("db.internal.example", 5432)
    evidence.admitted(_leg(), TransportPolicy(), owner="x")
    evidence.observe(TARGET, "y", origin, tls)

    a_begin = threading.Event()
    go_forget = threading.Event()
    a_forgot = threading.Event()
    go_fail = threading.Event()
    a_done = threading.Event()
    errors: list[BaseException] = []

    def run_a() -> None:
        try:
            with evidence.transaction():
                a_begin.set()
                assert go_forget.wait(5)
                evidence.forget("y")
                a_forgot.set()
                assert go_fail.wait(5)
                raise RuntimeError("a")

        except BaseException as error:
            errors.append(error)

        finally:
            a_done.set()

    worker = threading.Thread(target=run_a)
    worker.start()

    try:
        assert a_begin.wait(5)
        go_forget.set()
        assert a_forgot.wait(5)
        evidence.forget("x")
        go_fail.set()
        assert a_done.wait(5)

    finally:
        go_fail.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["a"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("y", "connection")]
    assert evidence.ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None


def test_extra_live_class_committed_recreation_and_drop_keep_the_active_restore() -> None:
    evidence = _evidence()
    other_leg = attrs.evolve(_leg(), stack="rustls")
    evidence.admitted(_leg(), TransportPolicy(), owner="x")

    a_begin = threading.Event()
    go_forget = threading.Event()
    a_forgot = threading.Event()
    go_fail = threading.Event()
    a_done = threading.Event()
    errors: list[BaseException] = []

    def run_a() -> None:
        try:
            with evidence.transaction():
                a_begin.set()
                assert go_forget.wait(5)
                evidence.forget("x")
                a_forgot.set()
                assert go_fail.wait(5)
                raise RuntimeError("a")

        except BaseException as error:
            errors.append(error)

        finally:
            a_done.set()

    worker = threading.Thread(target=run_a)
    worker.start()

    try:
        assert a_begin.wait(5)
        go_forget.set()
        assert a_forgot.wait(5)
        evidence.admitted(other_leg, TransportPolicy(), owner="y")
        evidence.forget("y")
        go_fail.set()
        assert a_done.wait(5)

    finally:
        go_fail.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["a"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("x", "leg")]
    assert evidence.ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None


def test_p22_rollback_restores_the_committed_overflow_latch_of_the_resolved_generation() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    tls = _hybrid_tls()
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    for port in range(evidence_module.MAX_ORIGINS):
        evidence.observe(TARGET, "base", ("base", port), tls)

    assert evidence._targets[TARGET].overflow is True

    a_begin = threading.Event()
    go_forget = threading.Event()
    a_forgot = threading.Event()
    go_fail = threading.Event()
    a_done = threading.Event()
    errors: list[BaseException] = []

    def run_a() -> None:
        try:
            with evidence.transaction():
                a_begin.set()
                assert go_forget.wait(5)
                evidence.forget("base")
                a_forgot.set()
                assert go_fail.wait(5)
                raise RuntimeError("a")

        except BaseException as error:
            errors.append(error)

        finally:
            a_done.set()

    worker = threading.Thread(target=run_a)
    worker.start()

    try:
        assert a_begin.wait(5)
        go_forget.set()
        assert a_forgot.wait(5)
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")

        for port in range(evidence_module.MAX_ORIGINS):
            evidence.observe(TARGET, "tenant-1", ("tenant", port), tls)

        assert evidence._targets[TARGET].overflow is True
        evidence.forget("tenant-1")
        assert TARGET not in evidence._targets
        go_fail.set()
        assert a_done.wait(5)

    finally:
        go_fail.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["a"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert len(restored.sources) == evidence_module.MAX_ORIGINS
    assert restored.overflow is True


def test_p23_dropping_the_current_generation_restores_the_journal_s_older_generation() -> None:
    evidence = _evidence()
    evidence.admitted(_leg(), TransportPolicy(), owner="x")

    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, lambda: evidence.forget("x"), message="a"
    )
    assert entered.wait(5)

    try:
        evidence.admitted(_leg(), TransportPolicy(), owner="y")
        release.set()
        assert done.wait(5)

    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["a"]
    evidence.forget("y")

    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert [(key[0], key[1]) for key in _sources(evidence)] == [("x", "leg")]
    assert evidence.ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None


def test_p24_forget_clears_a_dormant_generation_holding() -> None:
    evidence = _evidence()
    evidence.admitted(_leg(), TransportPolicy(), owner="x")
    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, lambda: evidence.forget("x"), message="a"
    )
    assert entered.wait(5)
    try:
        evidence.admitted(_leg(), TransportPolicy(), owner="y")
        release.set()
        assert done.wait(5)
    finally:
        release.set()
        worker.join(timeout=5)
    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["a"]
    evidence.forget("x")
    evidence.forget("y")
    assert TARGET not in evidence._targets
    assert evidence.ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None


def test_p25_collapse_keeps_the_newest_committed_field_of_a_retained_generation() -> None:
    evidence = _evidence()
    tenant_leg = attrs.evolve(_leg(), stack="rustls")
    tls = _hybrid_tls()
    evidence.admitted(_leg(), TransportPolicy(), owner="base")

    for port in range(evidence_module.MAX_ORIGINS):
        evidence.observe(TARGET, "fill", ("fill", port), tls)

    assert evidence._targets[TARGET].overflow is True
    evidence.forget("fill")
    assert evidence._targets[TARGET].overflow is False

    t_filled = threading.Event()
    t_go_commit = threading.Event()
    t_done = threading.Event()
    t_errors: list[BaseException] = []
    a_go_forget = threading.Event()
    a_hidden = threading.Event()
    a_go_fail = threading.Event()
    a_done = threading.Event()
    a_errors: list[BaseException] = []

    def run_t() -> None:
        try:
            with evidence.transaction():
                for port in range(evidence_module.MAX_ORIGINS):
                    evidence.observe(TARGET, "txn", ("txn", port), tls)

                t_filled.set()
                assert t_go_commit.wait(5)

        except BaseException as error:
            t_errors.append(error)

        finally:
            t_done.set()

    def run_a() -> None:
        try:
            with evidence.transaction():
                assert a_go_forget.wait(5)
                evidence.forget("base")
                evidence.forget("txn")
                a_hidden.set()
                assert a_go_fail.wait(5)
                raise RuntimeError("a")

        except BaseException as error:
            a_errors.append(error)

        finally:
            a_done.set()

    worker_t = threading.Thread(target=run_t)
    worker_a = threading.Thread(target=run_a)
    worker_t.start()
    worker_a.start()

    try:
        assert t_filled.wait(5)
        a_go_forget.set()
        assert a_hidden.wait(5)
        evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")

        for port in range(evidence_module.MAX_ORIGINS):
            evidence.observe(TARGET, "tenant-1", ("tenant", port), tls)

        assert evidence._targets[TARGET].overflow is True
        evidence.forget("tenant-1")
        t_go_commit.set()
        assert t_done.wait(5)
        a_go_fail.set()
        assert a_done.wait(5)

    finally:
        t_go_commit.set()
        a_go_forget.set()
        a_go_fail.set()
        worker_t.join(timeout=5)
        worker_a.join(timeout=5)

    assert not worker_t.is_alive()
    assert not worker_a.is_alive()
    assert t_errors == []
    assert [str(error) for error in a_errors] == ["a"]
    restored = evidence._targets[TARGET]
    assert (restored.scope, restored.implementation, restored.routed) == (
        CryptoScope.DEPLOYMENT,
        "python-ssl",
        False,
    )
    assert len(restored.sources) == evidence_module.MAX_ORIGINS
    assert restored.overflow is True
    record = evidence.ledger.current(TARGET, CryptoPurpose.TRANSPORT)
    assert record is not None
    assert "not_verified" in record.limitations
