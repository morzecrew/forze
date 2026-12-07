"""Tests for crypto requirements, evidence, the assessment and policies."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, get_args
from uuid import UUID
from zoneinfo import ZoneInfo

import hypothesis.strategies as st
import pytest
from hypothesis import given, settings

from forze.application.contracts.crypto import (
    COMPATIBLE,
    REPORTED_PURPOSES,
    CryptoEvidence,
    CryptoFinding,
    CryptoPolicy,
    CryptoProperty,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
    EvidenceLevel,
    FindingReason,
    KeyCustody,
    KeyIdentity,
    Limitation,
    SuiteId,
    assess,
)
from forze.application.contracts.crypto import assurance as assurance_module
from forze.base.crypto import SUITE_CATALOGUE
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import FrozenTimeSource, bind_time_source

pytestmark = pytest.mark.unit

# ----------------------- #

NOW = datetime(2027, 3, 1, 12, tzinfo=UTC)
DAY = timedelta(days=1)

GCM = SuiteId("fzev1/aes-256-gcm")
CHACHA = SuiteId("fzev1/chacha20-poly1305")
HYBRID = SuiteId("x25519mlkem768")


def _record(**fields: Any) -> CryptoEvidence:
    base: dict[str, Any] = {
        "component": "crypto.keyring/fzev1",
        "purpose": CryptoPurpose.AEAD_STORAGE,
        "implementation": "test",
        "observed_at": NOW,
    }

    return CryptoEvidence(**{**base, **fields})


def _requirement(**fields: Any) -> CryptoRequirement:
    return CryptoRequirement(**{"id": "r", "purpose": CryptoPurpose.AEAD_STORAGE, **fields})


def _findings(
    requirement: CryptoRequirement, *records: CryptoEvidence
) -> list[tuple[str, str]]:
    policy = CryptoPolicy(name="test/1", requirements=(requirement,))

    return [(f.status, f.reason) for f in assess(policy, records, now=NOW).findings]


def _legacy(until: datetime) -> dict[str, Any]:
    return {
        "permitted_suites": frozenset({CHACHA}),
        "legacy_suites": frozenset({GCM}),
        "legacy_allowed_until": until,
        "owner": "storage team",
    }


def _transport_kex() -> CryptoRequirement:
    return CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({HYBRID}),
        evidence_levels=frozenset({EvidenceLevel.NEGOTIATED, EvidenceLevel.VERIFIED}),
    )


def _leg(group: str, **fields: Any) -> CryptoEvidence:
    leg: dict[str, Any] = {
        "component": "http:payments",
        "purpose": CryptoPurpose.TRANSPORT,
        "level": EvidenceLevel.NEGOTIATED,
        "negotiated_suite": SuiteId(group),
    }

    return _record(**{**leg, **fields})


def _declaration_refused(error: pytest.ExceptionInfo[CoreException]) -> None:
    assert error.value.kind is ExceptionKind.CONFIGURATION
    assert error.value.code == "core.crypto.policy_declaration"


# ----------------------- #
# One case per reason: (requirement fields, records, expected status, expected reason).

_GCM_KEY = {"configured_suite": GCM}

_REASONS: dict[str, tuple[dict[str, Any], list[CryptoEvidence], str]] = {
    "satisfied": (
        {"required_properties": frozenset({CryptoProperty.KEY_256})},
        [_record(**_GCM_KEY)],
        "pass",
    ),
    "legacy_until": (_legacy(NOW + DAY), [_record(**_GCM_KEY)], "pass"),
    "no_component": ({"purpose": CryptoPurpose.KEM}, [], "not_applicable"),
    "no_reporter": ({}, [], "unknown"),
    "synthetic": ({}, [_record(synthetic=True, **_GCM_KEY)], "fail"),
    "verification_failed": ({}, [_record(verification="failed", **_GCM_KEY)], "fail"),
    "expired": ({}, [_record(expires_at=NOW, **_GCM_KEY)], "unknown"),
    "level_insufficient": (
        {"evidence_levels": frozenset({EvidenceLevel.NEGOTIATED})},
        [_record(**_GCM_KEY)],
        "unknown",
    ),
    "custody_unknown": (
        {"minimum_custody": KeyCustody.SOFTWARE},
        [_record(**_GCM_KEY)],
        "unknown",
    ),
    "custody_below_minimum": (
        {"minimum_custody": KeyCustody.REMOTE},
        [_record(custody=KeyCustody.SOFTWARE, **_GCM_KEY)],
        "fail",
    ),
    "no_suite": ({"permitted_suites": frozenset({GCM})}, [_record()], "unknown"),
    "unknown_suite": ({}, [_record(configured_suite=SuiteId("fzev9/aes-256-gcm"))], "fail"),
    "suite_not_permitted": (
        {"permitted_suites": frozenset({CHACHA})},
        [_record(**_GCM_KEY)],
        "fail",
    ),
    "legacy_expired": (_legacy(NOW), [_record(**_GCM_KEY)], "fail"),
    "parameter_mismatch": ({}, [_record(parameters={"key": 16}, **_GCM_KEY)], "fail"),
    "property_missing": (
        {"required_properties": frozenset({CryptoProperty.HEADER_AUTHENTICATED})},
        [_record(**_GCM_KEY)],
        "fail",
    ),
    "not_enforced": ({}, [_record(limitations=frozenset({"not_enforced"}), **_GCM_KEY)], "unknown"),
    "not_verified": ({}, [_record(limitations=frozenset({"not_verified"}), **_GCM_KEY)], "unknown"),
    "unobservable": ({}, [_record(limitations=frozenset({"unobservable"}), **_GCM_KEY)], "unknown"),
}


class TestEachReason:
    def test_the_table_covers_every_reason(self) -> None:
        assert set(_REASONS) == set(get_args(FindingReason))

    @pytest.mark.parametrize("reason", sorted(_REASONS))
    def test_reason(self, reason: str) -> None:
        fields, records, status = _REASONS[reason]

        assert _findings(_requirement(**fields), *records) == [(status, reason)]


# ....................... #


class TestAssessment:
    def test_the_policy_is_met_only_when_every_requirement_is(self) -> None:
        keyring = _record(**_GCM_KEY)
        kem = _requirement(id="kem", purpose=CryptoPurpose.KEM)
        key_256 = _requirement(id="a", required_properties=frozenset({CryptoProperty.KEY_256}))
        header = _requirement(
            id="b", required_properties=frozenset({CryptoProperty.HEADER_AUTHENTICATED})
        )

        def satisfied(*requirements: CryptoRequirement) -> bool:
            policy = CryptoPolicy(name="t/1", requirements=requirements)

            return assess(policy, [keyring], now=NOW).satisfied

        assert satisfied(key_256, kem)  # a pass and a not_applicable
        assert not satisfied(key_256, header)
        assert not satisfied(key_256, _requirement(id="c", purpose=CryptoPurpose.MAC))

    def test_a_requirement_is_met_only_when_every_matching_record_passes(self) -> None:
        requirement = _requirement(required_properties=frozenset({CryptoProperty.KEY_256}))
        good = _record(component="crypto.keyring/fzev1", **_GCM_KEY)
        bad = _record(component="crypto.keyring/fzec1", configured_suite=SuiteId("nope"))

        # Sorted by component: fzec1 before fzev1.
        assert _findings(requirement, good, bad) == [("fail", "unknown_suite"), ("pass", "satisfied")]

    def test_a_presence_record_reads_unknown_under_a_bare_requirement(self) -> None:
        presence = _record(
            component="crypto.kms",
            purpose=CryptoPurpose.KEY_WRAP,
            implementation="CustomKeyManagement",
            limitations=frozenset({"unobservable"}),
        )

        assert _findings(_requirement(purpose=CryptoPurpose.KEY_WRAP), presence) == [
            ("unknown", "unobservable")
        ]

    def test_configured_evidence_never_meets_a_negotiated_only_requirement(self) -> None:
        kex = _transport_kex()

        assert _findings(kex, _leg("x25519mlkem768", level=EvidenceLevel.CONFIGURED)) == [
            ("unknown", "level_insufficient")
        ]
        assert _findings(kex, _leg("x25519mlkem768")) == [("pass", "satisfied")]

    def test_the_negotiated_suite_is_judged_instead_of_the_configured_one(self) -> None:
        leg = _leg("x25519", configured_suite=HYBRID)

        assert _findings(_transport_kex(), leg) == [("fail", "suite_not_permitted")]

    def test_a_legacy_suite_passes_the_day_before_its_date_and_fails_on_it(self) -> None:
        record = _record(**_GCM_KEY)

        assert _findings(_requirement(**_legacy(NOW + DAY)), record) == [("pass", "legacy_until")]
        assert _findings(_requirement(**_legacy(NOW)), record) == [("fail", "legacy_expired")]
        assert _findings(_requirement(**_legacy(NOW - DAY)), record) == [
            ("fail", "legacy_expired")
        ]

    def test_dates_in_the_zone_of_now_are_judged_as_instants_across_a_repeated_hour(
        self,
    ) -> None:
        zone = ZoneInfo("America/New_York")
        # 2026-11-01 repeats 01:00-02:00: 01:45 (fold=0) is 05:45 UTC, 01:15 (fold=1) 06:15 UTC.
        deadline = datetime(2026, 11, 1, 1, 45, tzinfo=zone)
        now = datetime(2026, 11, 1, 1, 15, fold=1, tzinfo=zone)

        def judged(requirement: CryptoRequirement, record: CryptoEvidence) -> list[tuple[str, str]]:
            policy = CryptoPolicy(name="test/1", requirements=(requirement,))

            return [(f.status, f.reason) for f in assess(policy, [record], now=now).findings]

        assert judged(_requirement(), _record(observed_at=now, expires_at=deadline)) == [
            ("unknown", "expired")
        ]
        assert judged(_requirement(**_legacy(deadline)), _record(**_GCM_KEY, observed_at=now)) == [
            ("fail", "legacy_expired")
        ]

    def test_a_retired_suite_in_a_histogram_fails_and_a_zero_count_is_not_judged(self) -> None:
        requirement = _requirement(permitted_suites=frozenset({CHACHA}))

        seen = _record(configured_suite=CHACHA, observed_suites={CHACHA: 40, GCM: 2})
        unseen = _record(configured_suite=CHACHA, observed_suites={CHACHA: 40, GCM: 0})

        assert _findings(requirement, seen) == [("fail", "suite_not_permitted")]
        assert _findings(requirement, unseen) == [("pass", "satisfied")]

    def test_a_suite_of_another_purpose_is_not_permitted(self) -> None:
        kem = _requirement(
            purpose=CryptoPurpose.KEM,
            required_properties=frozenset({CryptoProperty.PQ_KEM}),
        )
        storage = _requirement()

        hybrid_group = _record(purpose=CryptoPurpose.KEM, configured_suite=HYBRID)
        group_as_storage = _record(configured_suite=HYBRID)

        assert _findings(kem, hybrid_group) == [("fail", "suite_not_permitted")]
        assert _findings(storage, group_as_storage) == [("fail", "suite_not_permitted")]

    def test_a_record_that_ands_families_passes_with_its_combined_properties(self) -> None:
        root = CryptoRequirement(
            id="signature.root",
            purpose=CryptoPurpose.SIGNATURE,
            scope=CryptoScope.SIGNING_ROOT,
            required_properties=frozenset(
                {CryptoProperty.PQ_SIGNATURE, CryptoProperty.HASH_BASED_SIGNATURE}
            ),
            minimum_custody=KeyCustody.REMOTE,
        )
        keyset = _record(
            component="signing.keyset:root",
            purpose=CryptoPurpose.SIGNATURE,
            scope=CryptoScope.SIGNING_ROOT,
            custody=KeyCustody.REMOTE,
            observed_properties=frozenset(
                {CryptoProperty.PQ_SIGNATURE, CryptoProperty.HASH_BASED_SIGNATURE}
            ),
        )
        lattice_only = _record(
            component="signing.keyset:root",
            purpose=CryptoPurpose.SIGNATURE,
            scope=CryptoScope.SIGNING_ROOT,
            custody=KeyCustody.REMOTE,
            observed_properties=frozenset({CryptoProperty.PQ_SIGNATURE}),
        )

        assert _findings(root, keyset) == [("pass", "satisfied")]
        assert _findings(root, lattice_only) == [("fail", "property_missing")]

    def test_a_data_key_size_other_than_the_suite_s_is_a_parameter_mismatch(self) -> None:
        requirement = _requirement(required_properties=frozenset({CryptoProperty.KEY_256}))

        assert _findings(requirement, _record(parameters={"key": 32}, **_GCM_KEY)) == [
            ("pass", "satisfied")
        ]
        assert _findings(requirement, _record(parameters={"key": 16}, **_GCM_KEY)) == [
            ("fail", "parameter_mismatch")
        ]

    def test_no_suite_and_no_observed_property_reads_unknown_when_properties_are_required(
        self,
    ) -> None:
        # A custom AEAD reports no suite: unknown, never a pass on the strength of a label.
        requirement = _requirement(required_properties=frozenset({CryptoProperty.KEY_256}))

        assert _findings(requirement, _record()) == [("unknown", "no_suite")]

    def test_an_empty_permitted_set_forbids_every_suite(self) -> None:
        no_equality_leak = CryptoRequirement(
            id="no-equality-leak",
            purpose=CryptoPurpose.DETERMINISTIC,
            scope=CryptoScope.TENANT_STORAGE,
            permitted_suites=frozenset(),
        )
        siv = _record(
            component="crypto.deterministic",
            purpose=CryptoPurpose.DETERMINISTIC,
            configured_suite=SuiteId("fzsiv1/aes-256-siv"),
        )

        assert _findings(no_equality_leak, siv) == [("fail", "suite_not_permitted")]

    def test_identical_findings_collapse_to_one(self) -> None:
        record = _record(**_GCM_KEY)

        assert _findings(_requirement(), record, record, _record(**_GCM_KEY)) == [
            ("pass", "satisfied")
        ]

    def test_no_policy_judges_nothing(self) -> None:
        assessment = assess(None, [_record(synthetic=True)], now=NOW)

        assert assessment.policy is None
        assert assessment.findings == ()
        assert assessment.assessed_at == NOW


# ....................... #


class TestLimitations:
    @pytest.mark.parametrize("code", get_args(Limitation))
    def test_each_code_caps_a_would_be_pass_at_unknown(self, code: str) -> None:
        record = _record(limitations=frozenset({code}), **_GCM_KEY)

        assert _findings(_requirement(), record) == [("unknown", code)]

    def test_the_first_code_in_sorted_order_is_the_reason(self) -> None:
        record = _record(limitations=frozenset({"unobservable", "not_verified"}), **_GCM_KEY)

        assert _findings(_requirement(), record) == [("unknown", "not_verified")]

    def test_an_unenforced_hybrid_leg_never_passes_transport_kex(self) -> None:
        leg = _leg("x25519mlkem768", limitations=frozenset({"not_enforced"}))

        assert _findings(_transport_kex(), leg) == [("unknown", "not_enforced")]

    @pytest.mark.parametrize(
        ("fields", "record_fields", "reason"),
        [
            ({}, {"synthetic": True}, "synthetic"),
            ({}, {"verification": "failed"}, "verification_failed"),
            ({"minimum_custody": KeyCustody.REMOTE}, {"custody": KeyCustody.NONE}, "custody_below_minimum"),
            ({"permitted_suites": frozenset({CHACHA})}, {}, "suite_not_permitted"),
            ({}, {"parameters": {"key": 24}}, "parameter_mismatch"),
            ({"required_properties": frozenset({CryptoProperty.PQ_KEM})}, {}, "property_missing"),
        ],
    )
    def test_a_limitation_never_lifts_a_fail(
        self, fields: dict[str, Any], record_fields: dict[str, Any], reason: str
    ) -> None:
        for code in get_args(Limitation):
            record = _record(limitations=frozenset({code}), **_GCM_KEY, **record_fields)

            assert _findings(_requirement(**fields), record) == [("fail", reason)]

    @pytest.mark.parametrize("limitations", [frozenset({"degraded"}), "unobservable"])
    def test_an_unknown_code_is_refused_at_construction(self, limitations: Any) -> None:
        with pytest.raises(CoreException) as error:
            _record(limitations=limitations)

        _declaration_refused(error)


# ....................... #


class TestMatching:
    def test_an_unmatched_requirement_is_unknown_unless_its_purpose_is_fully_reported(
        self,
    ) -> None:
        for purpose in CryptoPurpose:
            expected = (
                ("not_applicable", "no_component")
                if purpose in REPORTED_PURPOSES
                else ("unknown", "no_reporter")
            )

            assert _findings(_requirement(purpose=purpose)) == [expected]

    def test_a_purpose_given_as_its_text_judges_like_the_member(self) -> None:
        # CryptoRequirement and CryptoEvidence accept the value as plain text.
        requirement = _requirement(purpose="aead_storage")

        assert _findings(requirement, _record(**_GCM_KEY)) == [("pass", "satisfied")]
        assert _findings(_requirement(), _record(purpose="aead_storage", **_GCM_KEY)) == [
            ("pass", "satisfied")
        ]

    def test_reported_purposes_are_curated_per_release(self) -> None:
        # A purpose joins only when every framework component using it reports. key_wrap
        # waits for the portability archive sealer, whose key backend no registry polls.
        assert frozenset({CryptoPurpose.KEM}) == REPORTED_PURPOSES

    def test_the_plaintext_requirement_judges_only_plaintext_decoders(self) -> None:
        plaintext = _requirement(
            id="aead_storage.plaintext",
            component_prefix="plaintext:",
            required_properties=frozenset({CryptoProperty.PLAINTEXT_REFUSED}),
        )
        keyring = _record(**_GCM_KEY)
        tolerate = _record(component="plaintext:orders", **_GCM_KEY)
        reject = _record(
            component="plaintext:invoices",
            observed_properties=frozenset({CryptoProperty.PLAINTEXT_REFUSED}),
            **_GCM_KEY,
        )

        assert _findings(plaintext, keyring) == [("unknown", "no_reporter")]
        assert _findings(plaintext, keyring, tolerate, reject) == [
            ("pass", "satisfied"),
            ("fail", "property_missing"),
        ]

    def test_a_classical_group_is_not_permitted_and_an_uncatalogued_one_is_unknown(
        self,
    ) -> None:
        assert _findings(_transport_kex(), _leg("x25519")) == [("fail", "suite_not_permitted")]
        assert _findings(_transport_kex(), _leg("x448")) == [("fail", "unknown_suite")]

    def test_a_deployment_record_serves_every_scope_and_others_only_their_own(self) -> None:
        tenant = _requirement(scope=CryptoScope.TENANT_STORAGE)

        assert _findings(tenant, _record(**_GCM_KEY)) == [("pass", "satisfied")]
        assert _findings(tenant, _record(scope=CryptoScope.MESSAGING, **_GCM_KEY)) == [
            ("unknown", "no_reporter")
        ]
        assert _findings(_requirement(), _record(scope=CryptoScope.ARCHIVE, **_GCM_KEY)) == [
            ("pass", "satisfied")
        ]


# ....................... #

_POOL = (
    _record(component="crypto.keyring/fzev1", **_GCM_KEY),
    _record(component="crypto.keyring/fzev1", configured_suite=SuiteId("nope")),
    _record(component="crypto.keyring/fzec1", parameters={"key": 16}, **_GCM_KEY),
    _record(component="plaintext:orders", **_GCM_KEY),
    _record(
        component="crypto.kms",
        purpose=CryptoPurpose.KEY_WRAP,
        limitations=frozenset({"unobservable"}),
    ),
    _record(component="crypto.kms", purpose=CryptoPurpose.KEY_WRAP, custody=KeyCustody.REMOTE),
    _leg("x25519mlkem768"),
    _leg("x25519", observed_suites={HYBRID: 3, SuiteId("x448"): 1}),
    _record(component="mock", purpose=CryptoPurpose.KEY_WRAP, synthetic=True),
)

_POLICY = CryptoPolicy(
    name="permutation/1",
    requirements=(
        *COMPATIBLE.requirements,
        _transport_kex(),
        _requirement(
            id="aead_storage.plaintext",
            component_prefix="plaintext:",
            required_properties=frozenset({CryptoProperty.PLAINTEXT_REFUSED}),
        ),
        _requirement(id="kem", purpose=CryptoPurpose.KEM),
    ),
)


class TestOrderIndependence:
    @settings(max_examples=60, deadline=None)
    @given(data=st.data())
    def test_findings_do_not_depend_on_input_order(self, data: st.DataObject) -> None:
        records = data.draw(st.lists(st.sampled_from(_POOL), max_size=12))
        shuffled = data.draw(st.permutations(records))

        first = assess(_POLICY, records, now=NOW)
        second = assess(_POLICY, shuffled, now=NOW)

        assert first.findings == second.findings
        assert first.satisfied == second.satisfied
        assert list(first.findings) == sorted(
            first.findings, key=lambda f: (f.requirement, f.component or "", f.status, f.reason)
        )

    def test_a_failing_duplicate_fails_its_requirement_in_either_order(self) -> None:
        good, bad = _POOL[0], _POOL[1]
        requirement = _requirement(id="aead_storage")

        for records in ([good, bad], [bad, good]):
            policy = CryptoPolicy(name="t/1", requirements=(requirement,))
            assessment = assess(policy, records, now=NOW)

            assert not assessment.satisfied
            assert CryptoFinding(
                requirement="aead_storage",
                status="fail",
                reason="unknown_suite",
                component="crypto.keyring/fzev1",
            ) in assessment.findings

    def test_nothing_ambient_is_read_beyond_now(self) -> None:
        class Refusing:
            def now(self) -> datetime:
                raise AssertionError("assess read the clock")

            def uuid(self) -> UUID:
                raise AssertionError("assess read the clock")

            def monotonic(self) -> float:
                raise AssertionError("assess read the clock")

        records = list(_POOL)
        expected = assess(_POLICY, records, now=NOW)

        with bind_time_source(Refusing()):
            assert assess(_POLICY, records, now=NOW) == expected

        with bind_time_source(FrozenTimeSource(NOW + 400 * DAY)):
            assert assess(_POLICY, records, now=NOW) == expected


# ....................... #


class TestConstruction:
    @pytest.mark.parametrize(
        "fields",
        [
            {"permitted_suites": frozenset({SuiteId("fzev9/aes-256-gcm")})},
            {"permitted_suites": frozenset({SuiteId("FZEV1/AES-256-GCM")})},
            {**_legacy(NOW), "legacy_suites": frozenset({SuiteId("fzev0/des")})},
            {**_legacy(NOW), "legacy_allowed_until": None},
            {**_legacy(NOW), "owner": None},
            {**_legacy(NOW), "owner": ""},
            {**_legacy(NOW), "legacy_allowed_until": datetime(2027, 3, 1)},
        ],
    )
    def test_a_malformed_requirement_is_refused(self, fields: dict[str, Any]) -> None:
        with pytest.raises(CoreException) as error:
            _requirement(**fields)

        _declaration_refused(error)
        assert "fzev9" not in str(error.value)
        assert "FZEV1" not in str(error.value)

    @pytest.mark.parametrize(
        "fields",
        [
            {"observed_at": datetime(2027, 3, 1, 12)},
            {"expires_at": datetime(2027, 3, 2, 12)},
        ],
    )
    def test_evidence_refuses_a_naive_datetime(self, fields: dict[str, Any]) -> None:
        with pytest.raises(CoreException) as error:
            _record(**fields)

        _declaration_refused(error)

    def test_assess_refuses_a_naive_now(self) -> None:
        policy = CryptoPolicy(name="t/1", requirements=(_requirement(),))

        with pytest.raises(CoreException) as error:
            assess(policy, (_record(),), now=datetime(2027, 3, 1, 12))

        _declaration_refused(error)

    def test_a_suite_both_permitted_and_legacy_is_refused(self) -> None:
        with pytest.raises(CoreException) as error:
            _requirement(**{**_legacy(NOW), "permitted_suites": frozenset({GCM, CHACHA})})

        _declaration_refused(error)
        assert "fzev1" not in str(error.value)

    def test_a_policy_refuses_repeated_requirement_ids(self) -> None:
        with pytest.raises(CoreException) as error:
            CryptoPolicy(name="t/1", requirements=(_requirement(), _requirement()))

        _declaration_refused(error)

    def test_a_policy_refuses_an_uncatalogued_suite_in_its_suite_table(self) -> None:
        with pytest.raises(CoreException) as error:
            CryptoPolicy(name="t/1", suites={"read": frozenset({SuiteId("fzev9/x")})})

        _declaration_refused(error)
        assert "fzev9" not in str(error.value)

    def test_a_policy_refuses_an_unknown_mode(self) -> None:
        with pytest.raises(CoreException) as error:
            CryptoPolicy(name="t/1", mode="enfroce")  # type: ignore[arg-type]

        _declaration_refused(error)

    @pytest.mark.parametrize("ttl", [timedelta(0), -timedelta(seconds=1)], ids=["zero", "negative"])
    def test_a_policy_refuses_an_evidence_ttl_that_is_not_positive(self, ttl: timedelta) -> None:
        with pytest.raises(CoreException) as error:
            CryptoPolicy(name="t/1", evidence_ttl=ttl)

        _declaration_refused(error)

    def test_synthetic_accepts_only_a_bool(self) -> None:
        with pytest.raises(CoreException) as error:
            _record(synthetic=1)

        assert error.value.kind is ExceptionKind.CONFIGURATION

    def test_mappings_are_private_read_only_copies(self) -> None:
        suites = {"read": frozenset({GCM})}
        parameters: dict[str, int | str] = {"key": 32}
        policy = CryptoPolicy(name="t/1", suites=suites)  # type: ignore[arg-type]
        record = _record(parameters=parameters)

        suites["read"] = frozenset({SuiteId("fzev9/x")})
        parameters["key"] = 16

        assert policy.permits("read", GCM)
        assert record.parameters == {"key": 32}

        with pytest.raises(TypeError):
            policy.suites["issue"] = frozenset()  # type: ignore[index]

    def test_observed_at_comes_from_the_time_source(self) -> None:
        with bind_time_source(FrozenTimeSource(NOW)):
            record = CryptoEvidence(
                component="c", purpose=CryptoPurpose.KDF, implementation="test"
            )

        assert record.observed_at == NOW


# ....................... #


class TestCompatible:
    def test_snapshot(self) -> None:
        # A shipped preset never changes; a change is a new constant with a new name.
        assert CryptoPolicy(
            name="compatible/1",
            epoch=0,
            mode="report",
            suites=None,
            evidence_ttl=timedelta(minutes=15),
            requirements=(
                CryptoRequirement(
                    id="aead_storage",
                    purpose=CryptoPurpose.AEAD_STORAGE,
                    required_properties=frozenset({CryptoProperty.KEY_256}),
                ),
                CryptoRequirement(
                    id="deterministic",
                    purpose=CryptoPurpose.DETERMINISTIC,
                    required_properties=frozenset(
                        {CryptoProperty.KEY_256, CryptoProperty.NONCE_MISUSE_RESISTANT}
                    ),
                ),
                CryptoRequirement(
                    id="key_wrap",
                    purpose=CryptoPurpose.KEY_WRAP,
                    minimum_custody=KeyCustody.SOFTWARE,
                ),
            ),
        ) == COMPATIBLE

    def test_a_test_double_fails_it(self) -> None:
        double = _record(
            component="crypto.kms",
            purpose=CryptoPurpose.KEY_WRAP,
            custody=KeyCustody.NONE,
            synthetic=True,
        )
        findings = assess(COMPATIBLE, [double], now=NOW).findings

        assert CryptoFinding(
            requirement="key_wrap", status="fail", reason="synthetic", component="crypto.kms"
        ) in findings


# ....................... #


class TestPolicySuites:
    def test_unset_suites_permit_every_catalogued_suite_except_for_recovery(self) -> None:
        policy = CryptoPolicy(name="t/1")

        for suite_id in SUITE_CATALOGUE:
            for operation in ("issue", "read", "verify"):
                assert policy.permits(operation, suite_id)

            assert not policy.permits("recovery", suite_id)

        assert not policy.permits("read", "fzev9/x")

    def test_unset_suites_never_permit_a_suite_awaiting_review(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(assurance_module, "REVIEW_REQUIRED", frozenset({GCM}))
        policy = CryptoPolicy(name="t/1")

        assert not policy.permits("issue", GCM)
        assert policy.permits("issue", CHACHA)

    def test_an_operation_missing_from_the_table_may_use_nothing(self) -> None:
        policy = CryptoPolicy(name="t/1", suites={"read": frozenset({GCM})})

        assert policy.permits("read", GCM)
        assert not policy.permits("issue", GCM)

    def test_require_refuses_a_recovery_only_suite_for_read(self) -> None:
        policy = CryptoPolicy(
            name="t/1",
            suites={"read": frozenset({CHACHA}), "recovery": frozenset({GCM})},
        )

        assert policy.require("recovery", GCM) is SUITE_CATALOGUE[GCM]

        with pytest.raises(CoreException) as error:
            policy.require("read", GCM)

        assert error.value.kind is ExceptionKind.VALIDATION
        assert error.value.code == "core.crypto.policy_denied"
        assert GCM not in str(error.value)

    def test_require_refuses_an_uncatalogued_suite_unechoed(self) -> None:
        with pytest.raises(CoreException) as error:
            CryptoPolicy(name="t/1").require("read", "fzev9/aes-256-gcm")

        assert error.value.code == "core.crypto.unknown_suite"
        assert "fzev9" not in str(error.value)

    @pytest.mark.parametrize(
        ("purpose", "algorithm"),
        [
            (CryptoPurpose.KEY_WRAP, None),  # a key-encryption key is not a data key
            (CryptoPurpose.SIGNATURE, None),
            (CryptoPurpose.AEAD_STORAGE, "chacha20-poly1305"),
            (CryptoPurpose.AEAD_STORAGE, "AES-256-GCM"),
        ],
    )
    def test_require_refuses_a_mismatched_key_unechoed(
        self, purpose: CryptoPurpose, algorithm: str | None
    ) -> None:
        key = KeyIdentity(
            provider="vault:transit",
            key_id="secret-key-name",
            version="3",
            algorithm=algorithm,
            purpose=purpose,
            scope=None,
        )

        with pytest.raises(CoreException) as error:
            CryptoPolicy(name="t/1").require("issue", GCM, key=key)

        assert error.value.code == "core.crypto.key_purpose_mismatch"
        assert "secret-key-name" not in str(error.value)
        assert error.value.details is None

    @pytest.mark.parametrize("algorithm", [None, "aes-256-gcm"])
    def test_require_accepts_a_key_of_the_suite_s_purpose(self, algorithm: str | None) -> None:
        key = KeyIdentity(
            provider="local:abc",
            key_id="k",
            version="v1",
            algorithm=algorithm,
            purpose=CryptoPurpose.AEAD_STORAGE,
            scope="tenant-a",
        )

        assert CryptoPolicy(name="t/1").require("issue", GCM, key=key) is SUITE_CATALOGUE[GCM]
