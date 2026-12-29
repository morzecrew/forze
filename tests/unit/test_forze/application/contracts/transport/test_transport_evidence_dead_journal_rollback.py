"""Regression test for the rollback dormant-write interleaving dead-journal leak (#1306)."""

from __future__ import annotations

import contextlib
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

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
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.primitives import FrozenTimeSource, bind_time_source

TTL = timedelta(minutes=15)
NOW = datetime(2026, 1, 1, tzinfo=UTC)
TARGET = "forze_meilisearch:dead-journal"
ORIGIN = ("db.internal.example", 5432)
KEX = CryptoRequirement(
    id="transport.kex",
    purpose=CryptoPurpose.TRANSPORT,
    permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
)
TLS = MagicMock(
    version=lambda: "TLSv1.3",
    session_reused=False,
    group=lambda: "X25519MLKEM768",
)


def _leg() -> TransportLeg:
    return TransportLeg(
        target=TARGET,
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


def _evidence() -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="demo/1", requirements=(KEX,), mode="report", evidence_ttl=TTL)

    return TransportEvidence(ledger=ledger, policy=policy), ledger


class _Actor:
    def __init__(self, pool: ThreadPoolExecutor) -> None:
        self.pool = pool
        self.txns: list[object] = []

    def run(self, call: object, *args: object, **kwargs: object) -> object:
        def invoke() -> object:
            with bind_time_source(FrozenTimeSource(NOW)):
                return call(*args, **kwargs)  # type: ignore[operator]

        return self.pool.submit(invoke).result()

    def begin(self, evidence: TransportEvidence) -> None:
        txn = evidence.transaction()
        self.run(txn.__enter__)
        self.txns.append(txn)

    def fail(self) -> None:
        txn = self.txns.pop()

        def exit_failed() -> None:
            with contextlib.suppress(RuntimeError):
                txn.__exit__(RuntimeError, RuntimeError("failed"), None)  # type: ignore[union-attr]

        self.run(exit_failed)


def test_rollback_dormant_write_interleaving_discards_dead_journal() -> None:
    evidence, ledger = _evidence()
    evidence.admitted(_leg(), TransportPolicy(), owner="x")

    pool_t = ThreadPoolExecutor(max_workers=1, thread_name_prefix="dj-t")
    pool_a = ThreadPoolExecutor(max_workers=1, thread_name_prefix="dj-a")

    try:
        actor_t = _Actor(pool_t)
        actor_a = _Actor(pool_a)

        actor_t.begin(evidence)
        actor_t.run(evidence.forget, "x")
        actor_a.begin(evidence)
        actor_a.run(evidence.admitted, _leg(), TransportPolicy(), owner="y")
        actor_t.fail()
        actor_t.run(evidence.forget, "x")
        actor_a.fail()

    finally:
        pool_t.shutdown(wait=True)
        pool_a.shutdown(wait=True)

    assert TARGET not in evidence._targets
    assert TARGET not in evidence._journals
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
