"""The runtime evidence ledger and the point-of-use check over it."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import pytest

from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoEvidenceLedgerPort,
    CryptoPolicy,
    CryptoProperty,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
    EvidenceLevel,
    SuiteId,
    ensure_evidence,
)
from forze.application.contracts.crypto import assurance as assurance_module
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import FrozenTimeSource, bind_time_source

# ----------------------- #

NOW = datetime(2027, 3, 1, 12, tzinfo=UTC)
TTL = timedelta(minutes=15)
LEG = "transport:billing"
HYBRID = SuiteId("x25519mlkem768")


def _leg(group: str = HYBRID, **fields: Any) -> CryptoEvidence:
    base: dict[str, Any] = {
        "component": LEG,
        "purpose": CryptoPurpose.TRANSPORT,
        "implementation": "test",
        "scope": CryptoScope.EXTERNAL_API,
        "level": EvidenceLevel.NEGOTIATED,
        "negotiated_suite": SuiteId(group),
        "observed_at": NOW,
    }

    return CryptoEvidence(**{**base, **fields})


def _kex(**fields: Any) -> CryptoRequirement:
    base: dict[str, Any] = {
        "id": "transport.kex",
        "purpose": CryptoPurpose.TRANSPORT,
        "permitted_suites": frozenset({HYBRID}),
    }

    return CryptoRequirement(**{**base, **fields})


def _policy(mode: str = "enforce", *requirements: CryptoRequirement) -> CryptoPolicy:
    return CryptoPolicy(name="app/1", mode=mode, requirements=requirements or (_kex(),))  # type: ignore[arg-type]


def _ensure(ledger: CryptoEvidenceLedgerPort, policy: CryptoPolicy | None = None) -> None:
    ensure_evidence(
        policy or _policy(),
        ledger,
        component=LEG,
        purpose=CryptoPurpose.TRANSPORT,
        scope=CryptoScope.EXTERNAL_API,
    )


@pytest.fixture(autouse=True)
def frozen_now() -> Iterator[None]:
    with bind_time_source(FrozenTimeSource(NOW)):
        yield


@pytest.fixture
def point_of_use_log(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    # Structlog-backed, past caplog; and the once-per-component memory starts empty.
    spy = MagicMock()
    monkeypatch.setattr(assurance_module, "logger", spy)
    monkeypatch.setattr(assurance_module, "_REFUSALS_LOGGED", set())
    return spy


# ....................... #


class TestTheLedger:
    def test_it_implements_the_port(self) -> None:
        assert isinstance(InMemoryCryptoEvidenceLedger(), CryptoEvidenceLedgerPort)

    def test_a_record_expires_at_its_observation_plus_the_ttl(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
        ledger.record(_leg())

        current = ledger.current(LEG, CryptoPurpose.TRANSPORT)

        assert current is not None
        assert current.expires_at == NOW + TTL

        with bind_time_source(FrozenTimeSource(NOW + TTL - timedelta(seconds=1))):
            assert ledger.current(LEG, CryptoPurpose.TRANSPORT) is not None

        with bind_time_source(FrozenTimeSource(NOW + TTL)):
            assert ledger.current(LEG, CryptoPurpose.TRANSPORT) is None

    def test_it_exports_only_its_live_records(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
        ledger.record(_leg())

        assert [record.component for record in ledger.crypto_evidence()] == [LEG]

        with bind_time_source(FrozenTimeSource(NOW + TTL)):
            assert ledger.crypto_evidence() == ()

    def test_an_earlier_expiry_is_kept_and_a_later_one_capped(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)

        ledger.record(_leg(expires_at=NOW + timedelta(minutes=5)))
        early = ledger.current(LEG, CryptoPurpose.TRANSPORT)
        ledger.record(_leg(expires_at=NOW + timedelta(days=1)))
        late = ledger.current(LEG, CryptoPurpose.TRANSPORT)

        assert early is not None and early.expires_at == NOW + timedelta(minutes=5)
        assert late is not None and late.expires_at == NOW + TTL

    def test_the_cap_is_an_instant_across_a_repeated_hour(self) -> None:
        # 01:30 on 2026-11-01 happens twice in New York; the second (fold=1) is 06:30 UTC.
        zone = ZoneInfo("America/New_York")
        observed = datetime(2026, 11, 1, 1, 30, fold=1, tzinfo=zone)
        ledger = InMemoryCryptoEvidenceLedger(ttl=timedelta(minutes=10))

        with bind_time_source(FrozenTimeSource(datetime(2026, 11, 1, 6, 35, tzinfo=UTC))):
            ledger.record(_leg(observed_at=observed))
            current = ledger.current(LEG, CryptoPurpose.TRANSPORT)

        assert current is not None
        assert current.expires_at == datetime(2026, 11, 1, 6, 40, tzinfo=UTC)

    def test_a_newer_record_replaces_the_older(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg("x25519"))
        ledger.record(_leg())

        current = ledger.current(LEG, CryptoPurpose.TRANSPORT)

        assert current is not None and current.negotiated_suite == HYBRID

    def test_a_late_older_observation_does_not_replace_a_newer_one(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
        ledger.record(_leg("x25519"))
        ledger.record(_leg(observed_at=NOW - timedelta(minutes=1)))

        current = ledger.current(LEG, CryptoPurpose.TRANSPORT)

        assert current is not None and current.negotiated_suite == "x25519"

    def test_an_observation_from_before_an_invalidation_is_dropped(self) -> None:
        later = NOW + timedelta(minutes=1)
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)

        with bind_time_source(FrozenTimeSource(later)):
            ledger.invalidate(LEG)
            ledger.record(_leg())
            assert ledger.current(LEG, CryptoPurpose.TRANSPORT) is None

            ledger.invalidate()
            ledger.record(_leg(component="transport:audit"))
            assert ledger.current("transport:audit", CryptoPurpose.TRANSPORT) is None

            ledger.record(_leg(observed_at=later))
            assert ledger.current(LEG, CryptoPurpose.TRANSPORT) is not None

    def test_an_observation_dated_ahead_counts_from_now(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
        ledger.record(_leg(observed_at=NOW + timedelta(hours=1)))

        ahead = ledger.current(LEG, CryptoPurpose.TRANSPORT)

        assert ahead is not None and ahead.expires_at == NOW + TTL

        with bind_time_source(FrozenTimeSource(NOW + timedelta(minutes=1))):
            ledger.record(_leg("x25519", observed_at=NOW + timedelta(minutes=1)))
            current = ledger.current(LEG, CryptoPurpose.TRANSPORT)

        assert current is not None and current.negotiated_suite == "x25519"

    def test_invalidate_drops_one_component_or_every_one(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg())
        ledger.record(_leg(component="transport:audit"))
        ledger.record(_leg(purpose=CryptoPurpose.SIGNATURE, negotiated_suite=None))

        ledger.invalidate(LEG)

        assert ledger.current(LEG, CryptoPurpose.TRANSPORT) is None
        assert ledger.current(LEG, CryptoPurpose.SIGNATURE) is None
        assert ledger.current("transport:audit", CryptoPurpose.TRANSPORT) is not None

        ledger.invalidate()

        assert ledger.current("transport:audit", CryptoPurpose.TRANSPORT) is None


# ....................... #


class TestEnsureEvidence:
    def test_a_passing_record_passes(self, point_of_use_log: MagicMock) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg())

        _ensure(ledger)

        point_of_use_log.warning.assert_not_called()

    def test_with_no_matching_requirement_nothing_is_judged(self) -> None:
        signing = CryptoRequirement(id="signature", purpose=CryptoPurpose.SIGNATURE)
        archive_only = _kex(scope=CryptoScope.ARCHIVE)
        other_component = _kex(component_prefix="transport:audit")

        for requirement in (signing, archive_only, other_component):
            _ensure(InMemoryCryptoEvidenceLedger(), _policy("enforce", requirement))

    def test_an_absent_record_is_unknown(self) -> None:
        with pytest.raises(CoreException) as caught:
            _ensure(InMemoryCryptoEvidenceLedger())

        assert caught.value.kind is ExceptionKind.UNAVAILABLE
        assert caught.value.code == "core.crypto.evidence_unknown"

    def test_an_expired_record_is_unknown(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
        ledger.record(_leg())

        with bind_time_source(FrozenTimeSource(NOW + TTL)), pytest.raises(CoreException) as caught:
            _ensure(ledger)

        assert caught.value.code == "core.crypto.evidence_unknown"

    def test_an_absent_record_is_unknown_for_a_fully_reported_purpose_too(self) -> None:
        kem = CryptoRequirement(
            id="kem",
            purpose=CryptoPurpose.KEM,
            required_properties=frozenset({CryptoProperty.PQ_KEM}),
        )

        with pytest.raises(CoreException) as caught:
            ensure_evidence(
                _policy("enforce", kem),
                InMemoryCryptoEvidenceLedger(),
                component="kem:recipients",
                purpose=CryptoPurpose.KEM,
                scope=CryptoScope.MESSAGING,
            )

        assert caught.value.code == "core.crypto.evidence_unknown"

    @pytest.mark.parametrize(
        ("scope", "serves"),
        [
            (CryptoScope.EXTERNAL_API, True),
            (CryptoScope.DEPLOYMENT, True),
            (CryptoScope.MESSAGING, False),
        ],
    )
    def test_a_record_serves_only_its_own_scope(
        self, scope: CryptoScope, serves: bool, point_of_use_log: MagicMock
    ) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg(scope=scope))
        policy = _policy("enforce", _kex(scope=CryptoScope.EXTERNAL_API))

        if serves:
            _ensure(ledger, policy)
            return

        with pytest.raises(CoreException) as caught:
            _ensure(ledger, policy)

        assert caught.value.code == "core.crypto.evidence_unknown"
        assert point_of_use_log.warning.call_args.args[3:5] == ("unknown", "no_component")

    def test_a_limited_record_is_unknown(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg(limitations=frozenset({"not_enforced"})))

        with pytest.raises(CoreException) as caught:
            _ensure(ledger)

        assert caught.value.code == "core.crypto.evidence_unknown"

    def test_a_failing_record_is_denied_unechoed(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg("x25519"))

        with pytest.raises(CoreException) as caught:
            _ensure(ledger)

        assert caught.value.kind is ExceptionKind.VALIDATION
        assert caught.value.code == "core.crypto.policy_denied"
        assert caught.value.summary == "Crypto evidence does not meet the policy"
        assert not caught.value.details

    def test_a_fail_outranks_an_unknown(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg("x25519", level=EvidenceLevel.CONFIGURED))
        negotiated_only = _kex(
            id="negotiated", evidence_levels=frozenset({EvidenceLevel.NEGOTIATED})
        )

        with pytest.raises(CoreException) as caught:
            _ensure(ledger, _policy("enforce", _kex(), negotiated_only))

        assert caught.value.code == "core.crypto.policy_denied"

    def test_report_mode_refuses_nothing(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        ledger.record(_leg("x25519"))

        _ensure(ledger, _policy("report"))
        _ensure(InMemoryCryptoEvidenceLedger(), _policy("report"))

    @pytest.mark.parametrize("mode", ["report", "enforce"])
    def test_a_component_is_logged_once_without_values(
        self, mode: str, point_of_use_log: MagicMock
    ) -> None:
        for _ in range(3):
            with contextlib.suppress(CoreException):
                _ensure(InMemoryCryptoEvidenceLedger(), _policy(mode))

        point_of_use_log.warning.assert_called_once()
        assert point_of_use_log.warning.call_args.args[1:] == (
            LEG,
            "transport",
            "unknown",
            "expired",
            "app/1",
            mode,
        )
