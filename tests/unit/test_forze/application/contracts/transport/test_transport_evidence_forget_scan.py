"""Bounded forget/forget_admitted scans over live targets and dead-journal cleanup (#1302)."""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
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
NOW = datetime(2026, 1, 1, tzinfo=UTC)
KEX = CryptoRequirement(
    id="transport.kex",
    purpose=CryptoPurpose.TRANSPORT,
    permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
)
TARGET = "forze_meilisearch:scan"
ORIGIN = ("db.internal.example", 5432)


def _evidence() -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="report", evidence_ttl=TTL)

    return TransportEvidence(ledger=ledger, policy=policy), ledger


def _leg(target: str = TARGET) -> TransportLeg:
    return TransportLeg(
        target=target,
        kind="database",
        host=ORIGIN[0],
        port=ORIGIN[1],
        channel="tcp",
        encrypted=True,
        verifies_chain=True,
        verifies_hostname=True,
        min_tls=TlsFloor.TLS1_2,
        stack="python-ssl",
        policy_context=False,
        accepts_context=False,
    )


def _tls() -> MagicMock:
    return MagicMock(
        version=lambda: "TLSv1.3",
        session_reused=False,
        group=lambda: "X25519MLKEM768",
    )


def _start_blocked_transaction(
    evidence: TransportEvidence,
    action: Callable[[], None],
    *,
    message: str | None,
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

                if message is not None:
                    raise RuntimeError(message)

        except BaseException as error:
            errors.append(error)

        finally:
            done.set()

    worker = threading.Thread(target=run)
    worker.start()
    return worker, entered, release, done, errors


@attrs.define(slots=True)
class _SteppingClock:
    instant: datetime

    def now(self) -> datetime:
        return self.instant

    def uuid(self) -> UUID:
        return uuid4()

    def monotonic(self) -> float:
        return self.instant.timestamp()


def _assert_discarded(
    evidence: TransportEvidence,
    ledger: InMemoryCryptoEvidenceLedger,
    name: str,
) -> None:
    assert name not in evidence._targets
    assert name not in evidence._journals
    assert ledger.current(name, CryptoPurpose.TRANSPORT) is None


@attrs.define(slots=True, kw_only=True)
class _UnprunedEvidence(TransportEvidence):
    """The pre-#1302 scan behavior: dead journals are kept forever."""

    def _discard_dead_journal(self, name: str, journal: evidence_module._Journal) -> None:
        return None


def _source_view(source: evidence_module._Source) -> tuple[object, ...]:
    observation = source.observation

    return (
        source.retained,
        source.placeholder,
        source.enforced,
        source.passed_at,
        source.host,
        source.port,
        None
        if observation is None
        else (
            observation.verification,
            observation.handshake,
            observation.limitations,
            observation.negotiated,
            observation.observed_at,
            observation.route,
        ),
    )


def _facts_view(
    facts: evidence_module._TargetFacts | None,
) -> tuple[object, ...] | None:
    if facts is None:
        return None

    return (facts.scope, facts.implementation, facts.routed)


def _normalize(value: Any) -> Any:
    if isinstance(value, datetime):
        return "<time>"

    if isinstance(value, Mapping):
        return {key: _normalize(item) for key, item in value.items()}

    if isinstance(value, list):
        return [_normalize(item) for item in value]

    if isinstance(value, tuple):
        return tuple(_normalize(item) for item in value)

    return value


def _ledger_view(record: Any) -> tuple[object, ...] | None:
    if record is None:
        return None

    return (
        record.verification,
        record.level,
        record.limitations,
        record.negotiated_suite,
        record.observed_suites,
        record.observed_at,
        record.expires_at,
        tuple(sorted(record.parameters.items())),
    )


def _snapshot(
    evidence: TransportEvidence,
    ledger: InMemoryCryptoEvidenceLedger,
    names: list[str],
) -> dict[str, dict[str, object]]:
    snapshot: dict[str, dict[str, object]] = {}

    for name in names:
        target = evidence._targets.get(name)
        journal = evidence._journals.get(name)
        live_facts, live_sources = evidence._live_view(name)

        snapshot[name] = {
            "target": None
            if target is None
            else (
                target.scope,
                target.implementation,
                target.routed,
                tuple(
                    sorted(
                        (repr(key), _source_view(source)) for key, source in target.sources.items()
                    )
                ),
            ),
            "facts": _facts_view(evidence._resolve_target(name)),
            "live_facts": _facts_view(live_facts),
            "live_sources": tuple(
                sorted((repr(key), retained) for key, retained in live_sources.items())
            ),
            "ledger": _ledger_view(ledger.current(name, CryptoPurpose.TRANSPORT)),
            "generations": None
            if journal is None
            else [
                (
                    _facts_view(facts),
                    tuple(sorted(repr(key) for key in sources)),
                )
                for facts, sources in evidence._resolved_generations(journal)
            ],
        }

    return _normalize(snapshot)


def _has_recoverable_record(journal: evidence_module._Journal) -> bool:
    chains: list[evidence_module._JournalRecord | None] = [
        journal.facts,
        *journal.fields.values(),
        *journal.sources.values(),
    ]

    for tail in chains:
        record = tail

        while record is not None:
            if record.state != "committed" or record.owners:
                return True

            record = record.prev

    return False


def _exercise(evidence: TransportEvidence) -> list[str]:
    names: list[str] = []

    live = f"{TARGET}:live"
    closed = f"{TARGET}:closed"
    connected = f"{TARGET}:connected"
    expired = f"{TARGET}:expired"
    rolled_back = f"{TARGET}:rolled-back"
    nested = f"{TARGET}:nested"
    names.extend([live, closed, connected, expired, rolled_back, nested])

    # A live journal.
    evidence.admitted(_leg(live), TransportPolicy(), owner="live")

    # Targets closed by each removal method: dead journals in the old scan.
    evidence.admitted(_leg(closed), TransportPolicy(), owner="closed")
    evidence.forget("closed")
    evidence.admitted(_leg(f"{closed}:admitted"), TransportPolicy(), owner="closed")
    evidence.forget_admitted("closed")
    names.append(f"{closed}:admitted")

    # A connection kept to age out with the evidence TTL after forget_admitted.
    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(connected), TransportPolicy(), owner="conn")
        evidence.observe(connected, "conn", ORIGIN, _tls())
        evidence.forget_admitted("conn")

    # A journal emptied by expiry: its target lapses to no source and leaves the ledger.
    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(expired), TransportPolicy(), owner="expired")
        evidence.observe(expired, "expired", ORIGIN, _tls())
        evidence.forget_admitted("expired")

    with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
        evidence.reprobe_due()

    assert expired not in evidence._targets

    # An active transaction masking a committed generation whose sources can return
    # on rollback; another forget runs while the transaction is open.
    evidence.admitted(_leg(rolled_back), TransportPolicy(), owner="x")
    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, lambda: evidence.forget("x"), message="rollback"
    )
    assert entered.wait(5)

    try:
        evidence.forget("absent")
        evidence.forget_admitted("absent")
        evidence.admitted(_leg(rolled_back), TransportPolicy(), owner="y")
        release.set()
        assert done.wait(5)

    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["rollback"]
    evidence.forget("x")
    evidence.forget("y")

    # A nested transaction leaves a committed record owned by the outer transaction.
    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(nested), TransportPolicy(), owner="outer")
        evidence.admitted(_leg(nested), TransportPolicy(), owner="inner")

        with evidence.transaction():
            evidence.forget("inner")

        evidence.forget("absent")
        raise RuntimeError("outer")

    evidence.forget("absent")

    # Transactional removals: commit settles the dead journal.
    txn_commit = f"{TARGET}:txn-commit"
    with evidence.transaction():
        evidence.admitted(_leg(txn_commit), TransportPolicy(), owner="client")
        evidence.forget("client")

    nested_commit = f"{TARGET}:nested-commit"
    evidence.admitted(_leg(nested_commit), TransportPolicy(), owner="client")

    with evidence.transaction(), evidence.transaction():
        evidence.forget("client")

    # Expiry inside a transaction that commits.
    txn_expiry = f"{TARGET}:txn-expiry"
    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(txn_expiry), TransportPolicy(), owner="client")
        evidence.observe(txn_expiry, "client", ORIGIN, _tls())
        evidence.forget_admitted("client")

    with (
        bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))),
        evidence.transaction(),
    ):
        evidence.reprobe_due()

    # Expiry folded when the transaction commits: the transaction spans the TTL.
    commit_expiry = f"{TARGET}:commit-expiry"
    clock = _SteppingClock(NOW)

    with bind_time_source(clock):
        evidence.admitted(_leg(commit_expiry), TransportPolicy(), owner="client")
        evidence.observe(commit_expiry, "client", ORIGIN, _tls())

        with evidence.transaction():
            evidence.forget_admitted("client")
            clock.instant = NOW + TTL + timedelta(seconds=1)

    # Expiry folded by a new origin overflowing the target's origin cap.
    overflow_expiry = f"{TARGET}:overflow-expiry"

    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(overflow_expiry), TransportPolicy(), owner="seed")
        evidence.observe(overflow_expiry, "client", ORIGIN, _tls())

        for port in range(evidence_module.MAX_ORIGINS - 1):
            evidence.observe(overflow_expiry, "client", ("h", port), _tls())

        evidence.forget_admitted("client")
        evidence.forget("seed")

    with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
        evidence.admitted(
            attrs.evolve(_leg(overflow_expiry), host="new.example", port=443),
            TransportPolicy(),
            owner="new",
        )

    # An active transaction blocks the discard until its commit settles it.
    blocked_commit = f"{TARGET}:blocked-commit"
    evidence.admitted(_leg(blocked_commit), TransportPolicy(), owner="x")
    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, lambda: evidence.forget("x"), message=None
    )
    assert entered.wait(5)

    try:
        evidence.forget("absent")
        release.set()
        assert done.wait(5)

    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert errors == []

    # Rollback paths stay clean through _prune.
    txn_rollback = f"{TARGET}:txn-rollback"

    with pytest.raises(RuntimeError, match="txn-rollback"), evidence.transaction():
        evidence.admitted(_leg(txn_rollback), TransportPolicy(), owner="client")
        evidence.forget("client")
        raise RuntimeError("txn-rollback")

    nested_rollback = f"{TARGET}:nested-rollback"

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(nested_rollback), TransportPolicy(), owner="outer")

        with pytest.raises(RuntimeError, match="inner"), evidence.transaction():
            evidence.forget("outer")
            raise RuntimeError("inner")

        raise RuntimeError("outer")

    names.extend(
        [
            txn_commit,
            nested_commit,
            txn_expiry,
            commit_expiry,
            overflow_expiry,
            blocked_commit,
            txn_rollback,
            nested_rollback,
        ]
    )

    return names


def test_forget_scan_matches_unpruned_journal_outcomes(monkeypatch: pytest.MonkeyPatch) -> None:
    pruned, pruned_ledger = _evidence()
    unpruned = _UnprunedEvidence(
        ledger=InMemoryCryptoEvidenceLedger(ttl=TTL),
        policy=pruned.policy,
    )
    unpruned_ledger = unpruned.ledger

    names = _exercise(pruned)
    _exercise(unpruned)
    before = _snapshot(pruned, pruned_ledger, names)
    reference = _snapshot(unpruned, unpruned_ledger, names)

    for name in names:
        left = dict(before[name])
        right = dict(reference[name])
        left.pop("generations")
        right.pop("generations")
        assert left == right, name

        retained = unpruned._journals.get(name)

        if name in pruned._journals:
            assert before[name]["generations"] == reference[name]["generations"], name
            continue

        if retained is None:
            continue

        # Only a dead journal differs: no recoverable record, no generation holds a source.
        assert not _has_recoverable_record(retained)
        assert all(not sources for _, sources in unpruned._resolved_generations(retained))


def test_forget_drops_dead_journals_and_keeps_live_ones() -> None:
    evidence, ledger = _evidence()

    for index in range(5):
        target = f"{TARGET}:{index}"
        evidence.admitted(_leg(target), TransportPolicy(), owner="owner")
        evidence.forget("owner")
        assert target not in evidence._journals

    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="live")
    evidence.forget("absent")
    assert set(evidence._journals) == {TARGET}
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None


def test_forget_keeps_a_journal_with_another_owners_source() -> None:
    evidence, ledger = _evidence()
    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="a")
    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="b")

    evidence.forget("a")
    assert TARGET in evidence._journals
    assert ("b", "leg", ORIGIN) in set(evidence._targets[TARGET].sources)
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    evidence.forget("b")
    assert TARGET not in evidence._journals
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None


def test_reprobe_prunes_a_journal_that_expired_to_empty() -> None:
    evidence, ledger = _evidence()

    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        evidence.observe(TARGET, "client", ORIGIN, _tls())
        evidence.forget_admitted("client")

    assert TARGET in evidence._journals
    assert ("client", "connection") in {key[:2] for key in evidence._targets[TARGET].sources}

    with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
        evidence.reprobe_due()

    assert TARGET not in evidence._targets
    assert TARGET not in evidence._journals
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None


def test_transaction_commit_discards_a_journal_forgotten_in_the_transaction() -> None:
    evidence, ledger = _evidence()

    with evidence.transaction():
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        evidence.forget("client")

    _assert_discarded(evidence, ledger, TARGET)


def test_invalidating_a_live_target_keeps_its_journal() -> None:
    evidence, ledger = _evidence()
    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")

    evidence._ledger_invalidate(TARGET)

    assert TARGET in evidence._targets
    assert TARGET in evidence._journals
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None


def test_nested_commit_discards_a_journal_after_an_inner_forget() -> None:
    evidence, ledger = _evidence()
    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")

    with evidence.transaction():
        with evidence.transaction():
            evidence.forget("client")

        assert TARGET not in evidence._targets
        assert TARGET in evidence._journals

    _assert_discarded(evidence, ledger, TARGET)


def test_commit_discards_a_journal_expired_inside_the_transaction() -> None:
    evidence, ledger = _evidence()

    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        evidence.observe(TARGET, "client", ORIGIN, _tls())
        evidence.forget_admitted("client")

    with (
        bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))),
        evidence.transaction(),
    ):
        evidence.reprobe_due()

    _assert_discarded(evidence, ledger, TARGET)


def test_commit_refold_expiry_discards_the_journal() -> None:
    evidence, ledger = _evidence()
    clock = _SteppingClock(NOW)

    with bind_time_source(clock):
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        evidence.observe(TARGET, "client", ORIGIN, _tls())

        with evidence.transaction():
            evidence.forget_admitted("client")
            clock.instant = NOW + TTL + timedelta(seconds=1)

    _assert_discarded(evidence, ledger, TARGET)


def test_overflow_refold_expiry_discards_the_journal() -> None:
    evidence, ledger = _evidence()

    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="seed")
        evidence.observe(TARGET, "client", ORIGIN, _tls())

        for port in range(evidence_module.MAX_ORIGINS - 1):
            evidence.observe(TARGET, "client", ("h", port), _tls())

        evidence.forget_admitted("client")
        evidence.forget("seed")

    assert TARGET in evidence._targets
    assert TARGET in evidence._journals

    with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
        evidence.admitted(
            attrs.evolve(_leg(TARGET), host="new.example", port=443),
            TransportPolicy(),
            owner="new",
        )

    _assert_discarded(evidence, ledger, TARGET)


def test_commit_discards_a_journal_blocked_by_an_active_transaction() -> None:
    evidence, ledger = _evidence()
    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="x")
    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, lambda: evidence.forget("x"), message=None
    )
    assert entered.wait(5)

    try:
        evidence.forget("absent")
        assert TARGET not in evidence._targets
        assert TARGET in evidence._journals
        assert _has_recoverable_record(evidence._journals[TARGET])
        release.set()
        assert done.wait(5)

    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert errors == []
    _assert_discarded(evidence, ledger, TARGET)


def test_rollback_prunes_the_journal_of_a_forgotten_target() -> None:
    evidence, ledger = _evidence()

    with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        evidence.forget("client")
        raise RuntimeError("rollback")

    _assert_discarded(evidence, ledger, TARGET)


def test_nested_rollback_prunes_the_journal_of_a_forgotten_target() -> None:
    evidence, ledger = _evidence()

    with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="outer")

        with pytest.raises(RuntimeError, match="inner"), evidence.transaction():
            evidence.forget("outer")
            raise RuntimeError("inner")

        raise RuntimeError("outer")

    _assert_discarded(evidence, ledger, TARGET)


def test_forget_never_visits_journals_without_a_live_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence = _UnprunedEvidence(
        ledger=InMemoryCryptoEvidenceLedger(ttl=TTL),
        policy=_evidence()[0].policy,
    )

    with bind_time_source(FrozenTimeSource(NOW)):
        for index in range(5):
            target = f"{TARGET}:expired:{index}"
            evidence.admitted(_leg(target), TransportPolicy(), owner="expired")
            evidence.observe(target, "expired", ORIGIN, _tls())
            evidence.forget_admitted("expired")

    with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
        evidence.reprobe_due()

    dead = set(evidence._journals)
    assert len(dead) == 5
    assert not evidence._targets

    visited: list[str] = []
    original = evidence_module.TransportEvidence._resolved_generations

    def record(journal: evidence_module._Journal) -> list[Any]:
        visited.append("scan")
        return original(journal)

    monkeypatch.setattr(
        evidence_module.TransportEvidence, "_resolved_generations", staticmethod(record)
    )

    for owner in ("absent", "expired"):
        evidence.forget(owner)
        evidence.forget_admitted(owner)

    assert visited == []
    assert set(evidence._journals) == dead


def test_forget_admitted_drops_dead_journals_and_keeps_retained_connections() -> None:
    evidence, ledger = _evidence()

    with bind_time_source(FrozenTimeSource(NOW)):
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        evidence.observe(TARGET, "client", ORIGIN, _tls())
        evidence.forget_admitted("client")
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    assert TARGET in evidence._journals
    assert ("client", "connection") in {key[:2] for key in evidence._targets[TARGET].sources}

    evidence.forget_admitted("client")
    assert TARGET in evidence._journals

    with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
        evidence.reprobe_due()

    for _ in range(3):
        target = f"{TARGET}:adm:{_}"
        evidence.admitted(_leg(target), TransportPolicy(), owner="other")
        evidence.forget_admitted("other")
        assert target not in evidence._journals


def test_an_active_transaction_journal_is_not_discarded() -> None:
    evidence, ledger = _evidence()
    evidence.admitted(_leg(TARGET), TransportPolicy(), owner="x")
    worker, entered, release, done, errors = _start_blocked_transaction(
        evidence, lambda: evidence.forget("x"), message="boom"
    )
    assert entered.wait(5)

    try:
        evidence.forget("absent")
        evidence.forget_admitted("absent")
        assert TARGET in evidence._journals
        assert _has_recoverable_record(evidence._journals[TARGET])

        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="y")
        release.set()
        assert done.wait(5)

    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert [str(error) for error in errors] == ["boom"]
    assert TARGET in evidence._journals
    assert any(
        ("x", "leg", ORIGIN) in sources
        for _, sources in evidence._resolved_generations(evidence._journals[TARGET])
    )
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    evidence.forget("x")
    evidence.forget("y")
    assert TARGET not in evidence._journals
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
