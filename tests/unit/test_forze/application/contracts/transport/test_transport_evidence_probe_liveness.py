"""Probe liveness after a transaction restores a probe-capable source without an observation."""

from __future__ import annotations

import ssl
import threading
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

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
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.contracts.transport.kex import KexObservation
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.primitives import FrozenTimeSource, bind_time_source
from tests.support.tls_peer import wait_for_probes

TTL = timedelta(minutes=15)
TARGET = "forze_meilisearch:probe-liveness"
ORIGIN = ("db.internal.example", 5432)
ALT_ORIGIN = ("alt.example", 5443)
TENANT = ("pool", 1)
KEX = CryptoRequirement(
    id="transport.kex",
    purpose=CryptoPurpose.TRANSPORT,
    permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
)
SOURCE_KEY = ("x", "leg", ORIGIN)
TENANT_KEY = (TENANT, "leg", ORIGIN)
ALT_KEY = ("alt", "leg", ALT_ORIGIN)


def _evidence() -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="report", evidence_ttl=TTL)

    return TransportEvidence(ledger=ledger, policy=policy), ledger


def _enforcing_evidence() -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="enforce", evidence_ttl=TTL)

    return TransportEvidence(ledger=ledger, policy=policy), ledger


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
        accepts_context=True,
    )


def _transport() -> MagicMock:
    def context(**_: Any) -> ssl.SSLContext:
        return ssl.create_default_context()

    transport = MagicMock()
    transport.local_leg.return_value = None
    transport.client_context.side_effect = context

    return transport


def _strict_placeholder_target(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger, list[tuple[Any, ...]]]:
    evidence, ledger = _enforcing_evidence()
    monkeypatch.setattr(evidence_module, "held_groups", lambda _: ())
    calls: list[tuple[Any, ...]] = []

    def within(
        host: str,
        port: int,
        context: Any,
        timeout: float,
        *,
        enforced: bool = False,
    ) -> KexObservation:
        if host == ORIGIN[0]:
            return KexObservation(
                verification="passed",
                negotiated="x25519mlkem768",
                observed_at=datetime.now(UTC),
            )

        return KexObservation(
            verification="not_run",
            limitations=frozenset({"not_verified"}),
            handshake=False,
            observed_at=datetime.now(UTC),
        )

    def probe(*args: Any, **kwargs: Any) -> KexObservation:
        calls.append(args)

        return KexObservation(
            verification="failed",
            limitations=frozenset({"not_verified"}),
            handshake=False,
            observed_at=datetime.now(UTC),
        )

    monkeypatch.setattr(evidence_module, "_probe_within", within)
    monkeypatch.setattr(evidence_module, "probe_handshake", probe)
    context = ssl.create_default_context()
    passed_leg = _leg()
    alternative_leg = attrs.evolve(passed_leg, host="alt.example", port=5443)
    evidence.admitted(passed_leg, _transport(), context=context, refusing=True, owner="passed")
    evidence.admitted(
        alternative_leg,
        _transport(),
        context=context,
        refusing=True,
        alternative=True,
        owner="alt",
    )
    record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)
    assert record is not None
    assert record.verification == "passed"

    return evidence, ledger, calls


def _passed() -> KexObservation:
    return KexObservation(
        verification="passed",
        negotiated="x25519mlkem768",
        limitations=frozenset({"not_enforced"}),
        observed_at=datetime.now(UTC),
    )


def _tenant_routed_target(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[TransportEvidence, _Probe, TransportLeg]:
    evidence, _ = _evidence()
    probe = _Probe()
    monkeypatch.setattr(evidence_module, "probe_handshake", probe)
    leg = _leg()
    evidence.admitted(leg, _transport(), tenant=TENANT)
    wait_for_probes(evidence)
    assert len(probe.calls) == 1

    return evidence, probe, leg


@pytest.fixture
def capable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(evidence_module, "kex_capable", lambda: True)


class _Probe:
    """A counted probe stub whose first call can be held open by the test."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.entered = threading.Event()
        self.release = threading.Event()
        self.gate_first = False

    def __call__(self, *args: Any, **kwargs: Any) -> KexObservation:
        self.calls.append(args)

        if self.gate_first and len(self.calls) == 1:
            self.entered.set()
            assert self.release.wait(5), "the test did not release the first probe"

        return _passed()


@pytest.mark.usefixtures("capable")
def test_a_probe_dropped_while_a_transaction_hides_its_target_is_restarted_on_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, ledger = _evidence()
    probe = _Probe()
    probe.gate_first = True
    monkeypatch.setattr(evidence_module, "probe_handshake", probe)
    leg = _leg()
    evidence.admitted(leg, _transport(), owner="x")
    assert probe.entered.wait(5), "the first probe did not start"

    with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
        evidence.forget("x")
        assert TARGET not in evidence._targets
        probe.release.set()
        idle = threading.Event()
        evidence.when_idle(idle.set)
        assert idle.wait(5), "the hidden probe did not finish"
        assert TARGET not in evidence._targets
        raise RuntimeError("rollback")

    wait_for_probes(evidence)
    record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)

    assert len(probe.calls) == 2
    assert record is not None
    assert record.verification == "passed"


@pytest.mark.usefixtures("capable")
def test_re_admission_of_a_restored_source_without_an_observation_restarts_its_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, ledger = _evidence()
    probe = _Probe()
    monkeypatch.setattr(evidence_module, "probe_handshake", probe)
    leg = _leg()
    evidence.admitted(leg, _transport(), owner="x")
    wait_for_probes(evidence)
    source = evidence._targets[TARGET].sources[SOURCE_KEY]
    source.observation = None
    source.probing = False

    evidence.admitted(leg, _transport(), owner="x")
    wait_for_probes(evidence)
    record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)

    assert len(probe.calls) == 2
    assert source.observation is not None
    assert record is not None
    assert record.verification == "passed"


@pytest.mark.usefixtures("capable")
def test_reprobe_due_starts_a_missing_probe_for_a_restored_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, ledger = _evidence()
    probe = _Probe()
    monkeypatch.setattr(evidence_module, "probe_handshake", probe)
    leg = _leg()
    evidence.admitted(leg, _transport(), owner="x")
    wait_for_probes(evidence)
    source = evidence._targets[TARGET].sources[SOURCE_KEY]
    source.observation = None
    source.probing = False

    evidence.reprobe_due()
    wait_for_probes(evidence)
    record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)

    assert len(probe.calls) == 2
    assert source.observation is not None
    assert record is not None
    assert record.verification == "passed"


@pytest.mark.usefixtures("capable")
def test_a_strict_alternative_placeholder_is_never_renewed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, ledger, calls = _strict_placeholder_target(monkeypatch)

    evidence.reprobe_due()
    wait_for_probes(evidence)
    record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)

    assert calls == []
    assert record is not None
    assert record.verification == "passed"


@pytest.mark.usefixtures("capable")
def test_a_strict_alternative_placeholder_is_not_probed_by_materialize_restore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, ledger, calls = _strict_placeholder_target(monkeypatch)

    with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
        evidence.forget("passed")
        raise RuntimeError("rollback")

    wait_for_probes(evidence)
    record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)

    assert calls == []
    assert record is not None
    assert record.verification == "passed"


@pytest.mark.usefixtures("capable")
def test_renewal_does_not_probe_a_tenant_routed_leg_missing_an_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, _ = _evidence()
    probe = _Probe()
    monkeypatch.setattr(evidence_module, "probe_handshake", probe)
    leg = _leg()
    evidence.admitted(leg, _transport(), tenant=("pool", 1))
    wait_for_probes(evidence)
    source = evidence._targets[TARGET].sources[(("pool", 1), "leg", ORIGIN)]
    source.observation = None
    source.probing = False

    evidence.reprobe_due()
    wait_for_probes(evidence)

    assert len(probe.calls) == 1
    assert source.observation is None


@pytest.mark.usefixtures("capable")
def test_materialize_restore_does_not_probe_a_tenant_routed_leg_missing_an_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, probe, _ = _tenant_routed_target(monkeypatch)
    source = evidence._targets[TARGET].sources[TENANT_KEY]
    source.observation = None
    source.probing = False

    with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
        evidence.forget(TENANT)
        raise RuntimeError("rollback")

    wait_for_probes(evidence)

    assert len(probe.calls) == 1
    assert source.observation is None


@pytest.mark.usefixtures("capable")
def test_re_admission_does_not_probe_a_tenant_routed_leg_missing_an_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, probe, leg = _tenant_routed_target(monkeypatch)
    source = evidence._targets[TARGET].sources[TENANT_KEY]
    source.observation = None
    source.probing = False

    evidence.admitted(leg, _transport(), tenant=TENANT)
    wait_for_probes(evidence)

    assert len(probe.calls) == 1
    assert source.observation is None


@pytest.mark.usefixtures("capable")
@pytest.mark.parametrize("kind", ["tenant-routed", "strict-placeholder"])
@pytest.mark.parametrize(
    "trigger",
    ["renewal-missing", "renewal-stale", "materialize-restore", "report-readmission"],
)
def test_probe_due_paths_never_probe_a_routed_or_placeholder_source(
    trigger: str,
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if kind == "strict-placeholder" and trigger == "renewal-stale":
        pytest.skip("unreachable: a strict-alternative placeholder holds no observation to age out")

    if kind == "tenant-routed":
        evidence, probe, leg = _tenant_routed_target(monkeypatch)
        calls = probe.calls
        key = TENANT_KEY
    else:
        evidence, _, calls = _strict_placeholder_target(monkeypatch)
        key = ALT_KEY
        leg = attrs.evolve(_leg(), host=ALT_ORIGIN[0], port=ALT_ORIGIN[1])

    source = evidence._targets[TARGET].sources[key]
    before = len(calls)

    if trigger == "renewal-missing":
        source.observation = None
        source.probing = False
        expected = None
        evidence.reprobe_due()

    elif trigger == "renewal-stale":
        assert source.observation is not None
        source.observation = attrs.evolve(source.observation, observed_at=datetime.now(UTC) - TTL)
        expected = source.observation
        evidence.reprobe_due()

    elif trigger == "materialize-restore":
        source.observation = None
        source.probing = False
        expected = None
        owner = TENANT if kind == "tenant-routed" else "passed"

        with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
            evidence.forget(owner)
            raise RuntimeError("rollback")

    else:
        source.observation = None
        source.probing = False
        expected = None

        if kind == "tenant-routed":
            evidence.admitted(leg, _transport(), tenant=TENANT)
        else:
            evidence.admitted(leg, _transport(), owner="alt")

    wait_for_probes(evidence)
    current = evidence._targets[TARGET].sources[key]

    assert len(calls) == before
    assert current.observation is expected


@pytest.mark.usefixtures("capable")
def test_a_probe_start_failure_during_restore_keeps_the_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence, _ = _evidence()
    probe = _Probe()
    monkeypatch.setattr(evidence_module, "probe_handshake", probe)
    leg = _leg()
    now = datetime.now(UTC)
    later = now + TTL + timedelta(seconds=1)
    clock = FrozenTimeSource(now)

    with bind_time_source(clock):
        evidence.admitted(leg, _transport(), owner="x")
        wait_for_probes(evidence)
        tls = MagicMock(
            version=lambda: "TLSv1.3",
            session_reused=False,
            group=lambda: "X25519MLKEM768",
        )
        evidence.observe(TARGET, "closed", ORIGIN, tls)
        evidence.forget_admitted("closed")
        source = evidence._targets[TARGET].sources[SOURCE_KEY]
        source.observation = None
        source.probing = False

        def refused(self: threading.Thread) -> None:
            raise RuntimeError("can't start new thread")

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(threading.Thread, "start", refused)

            with pytest.raises(RuntimeError, match="rollback"), evidence.transaction():
                evidence.forget("x")
                clock.instant = later
                raise RuntimeError("rollback")
