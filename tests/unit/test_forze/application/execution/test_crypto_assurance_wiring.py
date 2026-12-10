"""The crypto step of a deps registry freeze: evidence, the policy, and what it escalates."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    COMPATIBLE,
    PQ_HIGH,
    PQ_STANDARD,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoEvidence,
    CryptoEvidenceDepKey,
    CryptoPolicy,
    CryptoPolicyDepKey,
    CryptoProperty,
    CryptoPurpose,
    CryptoRequirement,
    CryptoSuiteUse,
    DataKey,
    DataKeyBudget,
    EnvelopeCipher,
    KeyCustody,
    KeyRef,
    KeyringDepKey,
    PlaintextAcceptance,
    StaticKeyDirectory,
    SuiteId,
)
from forze.application.contracts.deps import DepKey, Deps
from forze.application.execution import (
    CryptoDepsModule,
    DepsRegistry,
    Exempt,
    ProductionPosture,
    WiringFinding,
    build_runtime,
    check_wiring,
)
from forze.application.execution import posture as posture_module
from forze.application.execution.deps import registry as registry_module
from forze.application.execution.operations.registry import OperationRegistry
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger, Keyring
from forze.base.exceptions import CoreException
from forze.base.scrubbing.policy import scrub_log_string
from forze.base.primitives import (
    SeededEntropySource,
    bind_entropy_source,
    bind_secret_entropy,
)
from forze_kms.aws import AwsKmsKeyManagement
from forze_kms.local import LocalKeyManagement
from forze_mock import MockDepsModule, MockKeyManagement
from tests.support.execution_context import context_from_modules

# ----------------------- #

MASTER = b"M" * 32
ROOT = b"R" * 32
KEY_ID = "tenant-cmk-7f3a"


class _Settings(BaseModel):
    env: str | None = None


def _posture(env: str | None = "production", *exempt: Exempt) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(env=env),
        environment="env",
        non_production=frozenset({"dev"}),
        exempt=exempt,
    )


class _SilentBackend:
    """A key backend of the application's own, which reports nothing about itself."""

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        raise AssertionError("not called")

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        raise AssertionError("not called")


class _DataKeySizes(_SilentBackend):
    """A key backend of the application's own that reports several data-key sizes."""

    def __init__(self, *sizes: int | str) -> None:
        self.sizes = sizes

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return tuple(
            CryptoEvidence(
                component="crypto.kms",
                purpose=CryptoPurpose.KEY_WRAP,
                implementation="app",
                custody=KeyCustody.REMOTE,
                parameters={"key": size},
            )
            for size in self.sizes
        )


class _UncataloguedAead:
    """An application's own AEAD, whose label the catalogue does not know."""

    algorithm = "AES-256-GCM-SIV"

    def seal(self, *, key: bytes, plaintext: bytes, aad: bytes = b"") -> tuple[bytes, bytes]:
        raise AssertionError("not called")

    def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        raise AssertionError("not called")


class _Refusing:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"evidence must not call the client ({name})")


class _Reporter:
    """A provider of the application's own that reports crypto evidence and nothing else."""

    def __init__(self, *records: CryptoEvidence) -> None:
        self.records = records

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return self.records


def _signer(**fields: Any) -> CryptoEvidence:
    return CryptoEvidence(
        component="app.signer", purpose=CryptoPurpose.SIGNATURE, implementation="app", **fields
    )


class _CustomSecretEntropy:
    def secret_bytes(self, n: int) -> bytes:
        return b"\x00" * n


def _module(kms: Any = None, **fields: Any) -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=kms if kms is not None else LocalKeyManagement(keys={KEY_ID: MASTER}),
        directory=StaticKeyDirectory(KeyRef(key_id=KEY_ID)),
        **fields,
    )


def _enforcing(*requirements: CryptoRequirement) -> CryptoPolicy:
    return CryptoPolicy(name="app/1", requirements=requirements)


_REMOTE_KEY_WRAP = CryptoRequirement(
    id="key_wrap", purpose=CryptoPurpose.KEY_WRAP, minimum_custody=KeyCustody.REMOTE
)
_LOCAL_FAILS = (
    "crypto:key_wrap:crypto.kms.local: fail: custody_below_minimum under crypto policy app/1"
)


@pytest.fixture
def freeze_log(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    # The application logger is structlog-backed and writes past caplog, so it is patched.
    spy = MagicMock()
    monkeypatch.setattr(registry_module, "_logger", spy)
    return spy


def _crypto_warnings(spy: MagicMock) -> list[tuple[Any, ...]]:
    return [c.args for c in spy.warning.call_args_list if c.args[0].startswith("Crypto")]


# ....................... #


class TestTheFreezeCollectsEvidence:
    def test_modules_and_providers_report_and_the_assessment_keeps_it(self) -> None:
        assessment = DepsRegistry.from_modules(_module()).freeze().crypto_assessment

        assert assessment is not None
        assert assessment.policy is None
        assert assessment.findings == ()
        by_component = {record.component: record for record in assessment.evidence}
        assert sorted(by_component) == [
            "crypto.keyring/fzec1",
            "crypto.keyring/fzev1",
            "crypto.kms.local",
            "plaintext:*",
        ]
        assert by_component["crypto.kms.local"].configured_suite == "kms/local-v2"
        assert by_component["crypto.keyring/fzev1"].configured_suite == "fzev1/aes-256-gcm"
        assert by_component["crypto.keyring/fzec1"].configured_suite == "fzec1/aes-256-gcm"
        # The keyring's data-key size is the one its key backend reports.
        assert dict(by_component["crypto.keyring/fzev1"].parameters) == {"key": 32}

    @pytest.mark.parametrize("built", [False, True], ids=["module", "built-deps"])
    def test_the_deterministic_cipher_reports_itself(self, built: bool) -> None:
        module = _module(deterministic_root=ROOT)
        registry = DepsRegistry.from_deps(module()) if built else DepsRegistry.from_modules(module)
        assessment = registry.freeze().crypto_assessment

        assert assessment is not None
        (record,) = [r for r in assessment.evidence if r.component == "crypto.deterministic"]
        assert record.configured_suite == "fzsiv1/aes-256-siv"
        assert not record.synthetic

    def test_a_key_wrap_requirement_nothing_matches_reads_unknown(self) -> None:
        deps = Deps.plain({CryptoPolicyDepKey: _enforcing(_REMOTE_KEY_WRAP)})

        assert [f.render() for f in DepsRegistry.from_deps(deps).freeze().posture_findings] == [
            "crypto:key_wrap: unknown: no_reporter under crypto policy app/1"
        ]

    def test_a_storage_requirement_reads_the_same_over_the_module_and_its_built_deps(
        self,
    ) -> None:
        storage = CryptoRequirement(id="storage", purpose=CryptoPurpose.AEAD_STORAGE)
        module = _module(required_crypto=_enforcing(storage))

        assert DepsRegistry.from_modules(module).freeze().posture_findings == ()
        assert DepsRegistry.from_deps(module()).freeze().posture_findings == ()

    def test_a_budgeted_keyring_reads_the_same_over_the_module_and_its_built_deps(
        self,
    ) -> None:
        storage = CryptoRequirement(id="storage", purpose=CryptoPurpose.AEAD_STORAGE)
        budget = DataKeyBudget(
            encrypt_max_uses=1 << 16,
            encrypt_ttl=timedelta(minutes=5),
            decrypt_ttl=timedelta(minutes=5),
        )
        module = _module(required_crypto=_enforcing(storage), budget=budget)
        over_module = DepsRegistry.from_modules(module).freeze().crypto_assessment
        over_deps = DepsRegistry.from_deps(module()).freeze().crypto_assessment

        assert over_module is not None and over_deps is not None
        assert over_module.findings == over_deps.findings
        assert [r.component for r in over_module.evidence] == [
            r.component for r in over_deps.evidence
        ]

    def test_built_deps_report_the_keyring_that_was_kept(self) -> None:
        directory = StaticKeyDirectory(KeyRef(key_id=KEY_ID))
        kept = Keyring(
            kms=LocalKeyManagement(keys={KEY_ID: MASTER}),
            aead=ChaCha20Poly1305Aead(),
            directory=directory,
        )
        displaced = Keyring(kms=MockKeyManagement(), aead=AesGcmAead(), directory=directory)
        registry = DepsRegistry.from_deps(
            Deps.plain({KeyringDepKey: displaced}, fallback=True),
            Deps.plain({KeyringDepKey: kept}),
        )
        assessment = registry.freeze().crypto_assessment

        assert assessment is not None
        assert [(r.component, r.configured_suite, r.synthetic) for r in assessment.evidence] == [
            ("crypto.keyring/fzev1", "fzev1/chacha20-poly1305", False),
            ("crypto.keyring/fzec1", "fzec1/chacha20-poly1305", False),
            ("crypto.kms.local", "kms/local-v2", False),
        ]

    def test_a_backend_registered_beside_a_keyring_holding_it_yields_one_finding(self) -> None:
        module = _module(required_crypto=_enforcing(_REMOTE_KEY_WRAP))
        frozen = DepsRegistry.from_modules(module).freeze()

        assert frozen.crypto_assessment is not None
        # Both the backend and the keyring report the backend's record; each copy is judged.
        assert [r.component for r in frozen.crypto_assessment.evidence].count(
            "crypto.kms.local"
        ) == 2
        assert [(f.component, f.status) for f in frozen.crypto_assessment.findings] == [
            ("crypto.kms.local", "fail")
        ]
        assert [f.render() for f in frozen.posture_findings] == [_LOCAL_FAILS]

    def test_an_envelope_cipher_s_aead_is_judged_beside_a_keyring_s(self) -> None:
        kms = LocalKeyManagement(keys={KEY_ID: MASTER})
        keyring = Keyring(
            kms=kms, aead=AesGcmAead(), directory=StaticKeyDirectory(KeyRef(key_id=KEY_ID))
        )
        storage = CryptoRequirement(id="storage", purpose=CryptoPurpose.AEAD_STORAGE)
        deps = Deps.plain(
            {
                KeyringDepKey: keyring,
                DepKey[object]("app.cipher"): EnvelopeCipher(kms=kms, aead=_UncataloguedAead()),
                CryptoPolicyDepKey: _enforcing(storage),
            }
        )

        assert [f.render() for f in DepsRegistry.from_deps(deps).freeze().posture_findings] == [
            "crypto:storage:crypto.envelope/fzev1: unknown: unobservable under crypto policy app/1"
        ]

    @pytest.mark.parametrize("holder", ["keyring", "envelope_cipher"])
    def test_a_key_backend_held_only_by_a_cipher_is_judged(self, holder: str) -> None:
        kms = LocalKeyManagement(keys={KEY_ID: MASTER})
        cipher = (
            Keyring(kms=kms, aead=AesGcmAead(), directory=StaticKeyDirectory(KeyRef(key_id=KEY_ID)))
            if holder == "keyring"
            else EnvelopeCipher(kms=kms, aead=AesGcmAead())
        )
        deps = Deps.plain(
            {
                DepKey[object]("app.cipher"): cipher,
                CryptoPolicyDepKey: _enforcing(_REMOTE_KEY_WRAP),
            }
        )

        assert [f.render() for f in DepsRegistry.from_deps(deps).freeze().posture_findings] == [
            _LOCAL_FAILS
        ]

    def test_a_backend_that_reports_nothing_gets_a_presence_record(self) -> None:
        assessment = (
            DepsRegistry.from_modules(_module(_SilentBackend(), required_crypto=COMPATIBLE))
            .freeze()
            .crypto_assessment
        )

        assert assessment is not None
        (presence,) = [r for r in assessment.evidence if r.component == "crypto.kms._SilentBackend"]
        assert presence.implementation == "_SilentBackend"
        assert presence.limitations == frozenset({"unobservable"})
        # COMPATIBLE asks for a custody the presence record cannot name.
        assert ("key_wrap", "unknown", "custody_unknown") in {
            (f.requirement, f.status, f.reason) for f in assessment.findings
        }
        # No data-key size is known, so the keyring records carry none.
        assert all(not r.parameters for r in assessment.evidence)

    def test_a_presence_record_reads_unknown_under_a_requirement_with_every_field_defaulted(
        self,
    ) -> None:
        bare = CryptoPolicy(
            name="bare/1",
            mode="report",
            requirements=(CryptoRequirement(id="kw", purpose=CryptoPurpose.KEY_WRAP),),
        )
        assessment = (
            DepsRegistry.from_modules(_module(_SilentBackend(), required_crypto=bare))
            .freeze()
            .crypto_assessment
        )

        assert assessment is not None
        assert [(f.status, f.reason) for f in assessment.findings] == [("unknown", "unobservable")]

    def test_a_backend_displaced_by_another_registration_reports_nothing(self) -> None:
        real = _module(deterministic_root=ROOT)
        assessment = DepsRegistry.from_modules(MockDepsModule(), real).freeze().crypto_assessment

        assert assessment is not None
        assert not [r for r in assessment.evidence if r.synthetic]

    def test_a_data_key_size_other_than_the_suite_s_fails_aead_storage(self) -> None:
        kms = AwsKmsKeyManagement(client=_Refusing(), dek_bytes=16)
        assessment = (
            DepsRegistry.from_modules(_module(kms, required_crypto=COMPATIBLE))
            .freeze()
            .crypto_assessment
        )

        assert assessment is not None
        assert {
            (f.component, f.status, f.reason)
            for f in assessment.findings
            if f.requirement == "aead_storage" and f.component.startswith("crypto.keyring/")
        } == {
            ("crypto.keyring/fzec1", "fail", "parameter_mismatch"),
            ("crypto.keyring/fzev1", "fail", "parameter_mismatch"),
        }

    def test_every_data_key_size_the_backend_reports_is_judged(self) -> None:
        assessment = (
            DepsRegistry.from_modules(_module(_DataKeySizes(32, 16), required_crypto=COMPATIBLE))
            .freeze()
            .crypto_assessment
        )

        assert assessment is not None
        assert sorted(
            (r.component, r.parameters["key"])
            for r in assessment.evidence
            if r.component.startswith("crypto.keyring/")
        ) == [
            ("crypto.keyring/fzec1", 16),
            ("crypto.keyring/fzec1", 32),
            ("crypto.keyring/fzev1", 16),
            ("crypto.keyring/fzev1", 32),
        ]
        assert {
            (f.component, f.status, f.reason)
            for f in assessment.findings
            if f.requirement == "aead_storage" and f.component.startswith("crypto.keyring/")
        } == {
            ("crypto.keyring/fzec1", "fail", "parameter_mismatch"),
            ("crypto.keyring/fzec1", "pass", "satisfied"),
            ("crypto.keyring/fzev1", "fail", "parameter_mismatch"),
            ("crypto.keyring/fzev1", "pass", "satisfied"),
        }
        assert not assessment.satisfied

    def test_a_size_reported_as_text_is_judged_beside_the_same_number(self) -> None:
        assessment = (
            DepsRegistry.from_modules(
                _module(_DataKeySizes(32, "32", 32), required_crypto=COMPATIBLE)
            )
            .freeze()
            .crypto_assessment
        )

        assert assessment is not None
        assert [
            r.parameters["key"]
            for r in assessment.evidence
            if r.component == "crypto.keyring/fzev1"
        ] == [32, "32"]
        assert {
            (f.status, f.reason)
            for f in assessment.findings
            if f.requirement == "aead_storage" and f.component == "crypto.keyring/fzev1"
        } == {("pass", "satisfied"), ("fail", "parameter_mismatch")}

    def test_a_registered_policy_that_is_not_a_crypto_policy_is_refused(self) -> None:
        deps = Deps.plain({CryptoPolicyDepKey: "compatible/1"})

        with pytest.raises(CoreException) as caught:
            DepsRegistry.from_deps(deps).freeze()

        assert caught.value.code == "core.crypto.policy_declaration"


# ....................... #


class TestWithoutAPolicy:
    def test_nothing_is_registered(self) -> None:
        store = DepsRegistry.from_modules(_module()).freeze().store

        assert not store.exists(CryptoPolicyDepKey)
        assert not store.exists(CryptoEvidenceDepKey)

    def test_posture_findings_are_unchanged_and_the_freeze_logs_nothing(
        self, freeze_log: MagicMock
    ) -> None:
        frozen = DepsRegistry.from_modules(_module(_SilentBackend())).freeze()

        assert frozen.posture_findings == ()
        assert _crypto_warnings(freeze_log) == []
        build_runtime(_module(_SilentBackend()), posture=_posture())


class TestWithAPolicy:
    def test_the_policy_and_a_ledger_with_its_ttl_are_registered(self) -> None:
        policy = CryptoPolicy(
            name="app/1", mode="report", requirements=(), evidence_ttl=timedelta(minutes=5)
        )
        ctx = context_from_modules(_module(required_crypto=policy))
        ledger = ctx.deps.provide(CryptoEvidenceDepKey)

        assert ctx.deps.provide(CryptoPolicyDepKey) is policy
        assert isinstance(ledger, InMemoryCryptoEvidenceLedger)
        assert ledger.ttl == timedelta(minutes=5)


# ....................... #


class TestReportVersusEnforce:
    def test_report_mode_logs_each_finding_once_and_escalates_none(
        self, freeze_log: MagicMock
    ) -> None:
        module = _module(_SilentBackend(), required_crypto=COMPATIBLE)
        frozen = DepsRegistry.from_modules(module).freeze()

        assert frozen.posture_findings == ()
        warnings = _crypto_warnings(freeze_log)
        # No deterministic root is wired, and nothing else reports that purpose.
        assert warnings == [
            (
                warnings[0][0],
                "crypto:deterministic",
                "unknown",
                "no_reporter",
                "compatible/1",
                "report",
            ),
            (
                warnings[0][0],
                "crypto:key_wrap:crypto.kms._SilentBackend",
                "unknown",
                "custody_unknown",
                "compatible/1",
                "report",
            ),
        ]
        build_runtime(module, posture=_posture())

    def test_the_scrubbed_log_line_keeps_the_component_and_the_status(
        self, freeze_log: MagicMock
    ) -> None:
        # Component names carry words the log scrubber masks a value after, such as
        # ``api_key`` and ``token``: a line that puts a colon there loses the status.
        reporter = _Reporter(
            *(
                CryptoEvidence(component=component, purpose=CryptoPurpose.MAC, implementation="app")
                for component in ("app.api_key", "app.refresh_token")
            )
        )
        policy = CryptoPolicy(
            name="app/1",
            mode="report",
            requirements=(
                CryptoRequirement(
                    id="mac",
                    purpose=CryptoPurpose.MAC,
                    required_properties=frozenset({CryptoProperty.KEY_256}),
                ),
            ),
        )
        DepsRegistry.from_deps(
            Deps.plain({DepKey[object]("app.reporter"): reporter, CryptoPolicyDepKey: policy})
        ).freeze()

        assert [scrub_log_string(w[0] % w[1:]) for w in _crypto_warnings(freeze_log)] == [
            "Crypto finding crypto:mac:app.api_key is unknown (no_suite) under crypto policy "
            "app/1, in report mode",
            "Crypto finding crypto:mac:app.refresh_token is unknown (no_suite) under crypto "
            "policy app/1, in report mode",
        ]

    def test_the_scrubbed_log_line_keeps_a_route_and_a_requirement_named_for_a_token(
        self, freeze_log: MagicMock
    ) -> None:
        reporter = _Reporter(
            CryptoEvidence(
                component="app.api_key:main", purpose=CryptoPurpose.MAC, implementation="app"
            )
        )
        policy = CryptoPolicy(
            name="app/1",
            mode="report",
            requirements=(
                CryptoRequirement(
                    id="token_floor",
                    purpose=CryptoPurpose.MAC,
                    required_properties=frozenset({CryptoProperty.KEY_256}),
                ),
            ),
        )
        DepsRegistry.from_deps(
            Deps.plain({DepKey[object]("app.reporter"): reporter, CryptoPolicyDepKey: policy})
        ).freeze()

        assert [scrub_log_string(w[0] % w[1:]) for w in _crypto_warnings(freeze_log)] == [
            "Crypto finding crypto:token_floor:app.api_key:main is unknown (no_suite) under "
            "crypto policy app/1, in report mode",
        ]

    def test_enforce_mode_escalates_every_finding_that_does_not_pass(
        self, freeze_log: MagicMock
    ) -> None:
        frozen = DepsRegistry.from_modules(
            _module(required_crypto=_enforcing(_REMOTE_KEY_WRAP))
        ).freeze()

        assert [f.render() for f in frozen.posture_findings] == [_LOCAL_FAILS]
        assert [f.source for f in frozen.posture_findings] == ["crypto"]
        assert [w[1] for w in _crypto_warnings(freeze_log)] == ["crypto:key_wrap:crypto.kms.local"]

    def test_a_requirement_nothing_reports_is_targeted_without_a_component(self) -> None:
        signing = CryptoRequirement(id="signature", purpose=CryptoPurpose.SIGNATURE)
        frozen = DepsRegistry.from_modules(_module(required_crypto=_enforcing(signing))).freeze()

        assert [f.render() for f in frozen.posture_findings] == [
            "crypto:signature: unknown: no_reporter under crypto policy app/1"
        ]

    def test_a_passing_policy_escalates_nothing(self, freeze_log: MagicMock) -> None:
        frozen = DepsRegistry.from_modules(
            _module(deterministic_root=ROOT, required_crypto=COMPATIBLE)
        ).freeze()

        assert frozen.crypto_assessment is not None
        assert frozen.crypto_assessment.satisfied
        assert frozen.posture_findings == ()
        assert _crypto_warnings(freeze_log) == []

    def test_check_wiring_reports_an_enforced_finding(self) -> None:
        report = check_wiring(
            OperationRegistry().freeze(),
            lambda: context_from_modules(_module(required_crypto=_enforcing(_REMOTE_KEY_WRAP))),
            posture=_posture(),
        )

        assert [f.render() for f in report.findings] == [_LOCAL_FAILS]
        assert not report.ok

    def test_the_runtime_refuses_it_in_production(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(_module(required_crypto=_enforcing(_REMOTE_KEY_WRAP)), posture=_posture())

        assert caught.value.code == "production_posture_refused"
        assert _LOCAL_FAILS in caught.value.summary

    def test_outside_production_or_exempted_it_boots(self) -> None:
        module = _module(required_crypto=_enforcing(_REMOTE_KEY_WRAP))
        exempt = Exempt(
            target="crypto:key_wrap:crypto.kms.local", reason="local keys until the HSM"
        )

        build_runtime(module, posture=_posture("dev"))
        build_runtime(module, posture=_posture("production", exempt))

    def test_no_value_reaches_a_refusal_or_a_log(
        self, freeze_log: MagicMock, capsys: pytest.CaptureFixture[str]
    ) -> None:
        policy = _enforcing(
            _REMOTE_KEY_WRAP,
            CryptoRequirement(id="signature", purpose=CryptoPurpose.SIGNATURE),
        )
        module = _module(deterministic_root=ROOT, required_crypto=policy)

        with pytest.raises(CoreException) as caught:
            build_runtime(module, posture=_posture())

        captured = capsys.readouterr()
        texts = (
            caught.value.summary,
            repr(caught.value.details),
            repr(freeze_log.mock_calls),
            captured.out,
            captured.err,
        )

        for value in (KEY_ID, MASTER.decode(), ROOT.decode()):
            for text in texts:
                assert value not in text


# ....................... #

# What a keyring over local keys cannot show under the standard preset: every purpose nothing
# here reports. kem reads not_applicable, since no framework component uses it.
_UNREPORTED = [
    "crypto:bearer_secret",
    "crypto:commitment",
    "crypto:deterministic",
    "crypto:mac",
    "crypto:password_hash",
    "crypto:signature",
    "crypto:transport.kex",
]
# The decoders report, and the default tolerate does not refuse plaintext.
_TOLERATED = "crypto:aead_storage.plaintext:plaintext:*"


class TestStrictPresets:
    def test_the_canary_boots_and_logs_what_enforcing_refuses(self, freeze_log: MagicMock) -> None:
        canary = _module(required_crypto=PQ_STANDARD.reporting())
        frozen = DepsRegistry.from_modules(canary).freeze()

        assert frozen.posture_findings == ()
        assert [(w[1], w[2], w[3], w[4], w[5]) for w in _crypto_warnings(freeze_log)] == [
            (_TOLERATED, "fail", "property_missing", "pq-standard/1", "report"),
            *((t, "unknown", "no_reporter", "pq-standard/1", "report") for t in _UNREPORTED),
        ]
        build_runtime(canary, posture=_posture())

        report = check_wiring(
            OperationRegistry().freeze(),
            lambda: context_from_modules(_module(required_crypto=PQ_STANDARD)),
            posture=_posture(),
        )

        assert [f.target for f in report.findings] == [_TOLERATED, *_UNREPORTED]
        assert not report.ok

    def test_enforcing_refuses_in_production_until_each_gap_is_exempted(self) -> None:
        # Refusing plaintext closes the decoders' gap; only the unreported purposes remain.
        module = _module(
            required_crypto=PQ_STANDARD, plaintext=PlaintextAcceptance(default="reject")
        )

        with pytest.raises(CoreException) as caught:
            build_runtime(module, posture=_posture())

        assert caught.value.code == "production_posture_refused"
        assert "crypto:signature: unknown: no_reporter under crypto policy pq-standard/1" in (
            caught.value.summary
        )

        exempt = [Exempt(target=t, reason="no reporter in this release") for t in _UNREPORTED]

        build_runtime(module, posture=_posture("dev"))
        build_runtime(module, posture=_posture("production", *exempt))

    def test_the_high_preset_fails_local_keys_and_v1_envelopes(self) -> None:
        frozen = DepsRegistry.from_modules(_module(required_crypto=PQ_HIGH)).freeze()

        assert [f.render() for f in frozen.posture_findings if "unknown" not in f.rule] == [
            "crypto:aead_storage:crypto.keyring/fzec1: fail: property_missing under crypto "
            "policy pq-high/1",
            "crypto:aead_storage:crypto.keyring/fzev1: fail: property_missing under crypto "
            "policy pq-high/1",
            # The decoders' record names the keyring's suite, so it fails the same way.
            "crypto:aead_storage:plaintext:*: fail: property_missing under crypto policy pq-high/1",
            f"{_TOLERATED}: fail: property_missing under crypto policy pq-high/1",
            "crypto:key_wrap:crypto.kms.local: fail: custody_below_minimum under crypto "
            "policy pq-high/1",
        ]


# ....................... #


class TestRefusalsThatNeedNoRequirement:
    def test_a_test_double_fails_compatible_too(self) -> None:
        assessment = (
            DepsRegistry.from_modules(_module(MockKeyManagement(), required_crypto=COMPATIBLE))
            .freeze()
            .crypto_assessment
        )

        assert assessment is not None
        assert ("key_wrap", "crypto.kms.mock", "fail", "synthetic") in {
            (f.requirement, f.component, f.status, f.reason) for f in assessment.findings
        }

    def test_any_synthetic_record_is_refused_in_production(self) -> None:
        deps = Deps.plain({DepKey[object]("app.signer"): _Reporter(_signer(synthetic=True))})

        with pytest.raises(CoreException) as caught:
            build_runtime(deps=deps, posture=_posture())

        assert "crypto:synthetic:app.signer: a test double reports this component" in (
            caught.value.summary
        )

    def test_non_system_secret_entropy_is_refused_in_production(self) -> None:
        with bind_secret_entropy(_CustomSecretEntropy()):
            frozen = DepsRegistry.from_modules(_module()).freeze()

            with pytest.raises(CoreException) as caught:
                build_runtime(_module(), posture=_posture())

        assert [f.render() for f in frozen.posture_findings] == [
            "crypto:entropy.secret: durable-secret entropy is not the system CSPRNG"
        ]
        assert frozen.crypto_assessment is not None
        (record,) = [r for r in frozen.crypto_assessment.evidence if r.synthetic]
        assert (record.component, record.purpose) == ("entropy.secret", "bearer_secret")
        assert "crypto:entropy.secret" in caught.value.summary

    def test_seeded_replayable_entropy_is_refused_in_production(self) -> None:
        with (
            bind_entropy_source(SeededEntropySource(seed=7)),
            pytest.raises(CoreException) as caught,
        ):
            build_runtime(_module(), posture=_posture())

        assert "crypto:entropy.replayable: replayable entropy is seeded" in caught.value.summary

    def test_outside_production_or_exempted_they_boot(self) -> None:
        exempt = (
            Exempt(target="crypto:entropy.secret", reason="a hardware RNG, reviewed"),
            Exempt(target="crypto:entropy.replayable", reason="a replay harness"),
        )

        with (
            bind_secret_entropy(_CustomSecretEntropy()),
            bind_entropy_source(SeededEntropySource(seed=7)),
        ):
            build_runtime(_module(), posture=_posture("dev"))
            build_runtime(_module(), posture=_posture("production", *exempt))


class TestSuitesAwaitingReview:
    @pytest.fixture
    def awaiting(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            registry_module,
            "REVIEW_REQUIRED",
            frozenset({SuiteId("fzev1/aes-256-gcm"), SuiteId("x25519mlkem768")}),
        )

    @pytest.mark.usefixtures("awaiting")
    def test_a_reported_suite_is_refused_even_when_exempted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spy = MagicMock()
        monkeypatch.setattr(posture_module, "logger", spy)
        target = "crypto:review_required:fzev1/aes-256-gcm"

        with pytest.raises(CoreException) as caught:
            build_runtime(
                _module(), posture=_posture("production", Exempt(target=target, reason="tried"))
            )

        assert f"{target}: suite awaits independent review" in caught.value.summary
        assert "x25519mlkem768" not in caught.value.summary
        spy.warning.assert_called_once()
        assert spy.warning.call_args.args[1] == target

    @pytest.mark.usefixtures("awaiting")
    @pytest.mark.parametrize("where", ["permitted", "legacy", "operation"])
    def test_a_suite_named_only_by_the_policy_is_refused(self, where: str) -> None:
        hybrid = frozenset({SuiteId("x25519mlkem768")})
        kex = CryptoRequirement(
            id="transport.kex",
            purpose=CryptoPurpose.TRANSPORT,
            permitted_suites=hybrid if where == "permitted" else None,
            legacy_suites=hybrid if where == "legacy" else frozenset(),
            legacy_allowed_until=datetime(2099, 1, 1, tzinfo=UTC) if where == "legacy" else None,
            owner="platform" if where == "legacy" else None,
        )
        policy = CryptoPolicy(
            name="app/1",
            mode="report",
            requirements=(kex,),
            suites={"issue": hybrid} if where == "operation" else None,
        )
        frozen = DepsRegistry.from_modules(
            _module(MockKeyManagement(), required_crypto=policy)
        ).freeze()

        review = [f for f in frozen.posture_findings if "review_required" in f.target]
        assert [(f.target, f.exemptable) for f in review] == [
            ("crypto:review_required:fzev1/aes-256-gcm", False),
            ("crypto:review_required:x25519mlkem768", False),
        ]

    @pytest.mark.usefixtures("awaiting")
    @pytest.mark.parametrize(("count", "refused"), [(0, False), (1, True)])
    def test_an_observed_suite_counts_only_when_it_was_seen(
        self, count: int, refused: bool
    ) -> None:
        reporter = _Reporter(_signer(observed_suites={SuiteId("x25519mlkem768"): count}))
        frozen = DepsRegistry.from_deps(
            Deps.plain({DepKey[object]("app.signer"): reporter})
        ).freeze()

        assert [f.target for f in frozen.posture_findings] == (
            ["crypto:review_required:x25519mlkem768"] if refused else []
        )

    @pytest.mark.usefixtures("awaiting")
    def test_an_exemptable_duplicate_reported_first_does_not_lift_it(self) -> None:
        target = "crypto:review_required:x25519mlkem768"
        echo = WiringFinding(source="app", target=target, rule="suite awaits independent review")

        class _Echo(_Reporter):
            def posture_findings(self) -> tuple[WiringFinding, ...]:
                return (echo,)

        reporter = _Echo(_signer(configured_suite=SuiteId("x25519mlkem768")))
        deps = Deps.plain({DepKey[object]("app.signer"): reporter})
        frozen = DepsRegistry.from_deps(deps).freeze()

        assert [(f.source, f.target, f.exemptable) for f in frozen.posture_findings] == [
            ("app", target, False)
        ]

        with pytest.raises(CoreException) as caught:
            build_runtime(
                deps=deps, posture=_posture("production", Exempt(target=target, reason="tried"))
            )

        assert target in caught.value.summary

    @pytest.mark.usefixtures("awaiting")
    def test_outside_production_it_boots(self) -> None:
        build_runtime(_module(), posture=_posture("dev"))

    def test_with_nothing_awaiting_review_nothing_is_refused(self) -> None:
        build_runtime(_module(), posture=_posture())


class _SuiteUser:
    """A provider of the application's own that names the suites it uses."""

    def __init__(self, *uses: tuple[str, str]) -> None:
        self.uses = uses

    def crypto_suite_uses(self) -> tuple[CryptoSuiteUse, ...]:
        return tuple(
            CryptoSuiteUse(component="app.tokens", operation=op, suite=suite)  # type: ignore[arg-type]
            for op, suite in self.uses
        )


class TestSuitesThePolicyMustPermit:
    _POLICY = CryptoPolicy(
        name="app/1", mode="report", suites={"verify": frozenset({SuiteId("jws/ml-dsa-65")})}
    )

    def _freeze(self, user: _SuiteUser, policy: CryptoPolicy | None) -> None:
        DepsRegistry.from_modules(_module(required_crypto=policy)).with_deps(
            Deps.plain({DepKey[object]("app.tokens"): user})
        ).freeze()

    def test_a_suite_outside_the_operation_s_set_is_refused_in_either_mode(self) -> None:
        with pytest.raises(CoreException) as caught:
            self._freeze(_SuiteUser(("verify", "jws/es256")), self._POLICY)

        assert caught.value.kind == "configuration"
        assert caught.value.code == "core.crypto.policy_denied"
        assert caught.value.summary.startswith(
            "Crypto policy 'app/1' does not permit jws/es256 for verify, which app.tokens uses"
        )

    def test_a_permitted_suite_or_no_policy_boots(self) -> None:
        self._freeze(_SuiteUser(("verify", "jws/ml-dsa-65")), self._POLICY)
        self._freeze(_SuiteUser(("issue", "jws/es256"), ("verify", "app/sig")), None)

    def test_an_uncatalogued_suite_is_refused_without_its_id(self) -> None:
        with pytest.raises(CoreException) as caught:
            self._freeze(_SuiteUser(("verify", "app/sig")), COMPATIBLE)

        assert "app/sig" not in caught.value.summary
        assert "a suite outside the catalogue for verify" in caught.value.summary


# ....................... #


def test_a_provider_registered_as_built_deps_reports_too() -> None:
    deps = Deps.plain({DepKey[object]("app.kms"): MockKeyManagement()})
    frozen = DepsRegistry.from_deps(deps).freeze()

    # Reported twice, as evidence and as the mock's own posture finding, and listed once.
    assert frozen.crypto_assessment is not None
    assert [r.component for r in frozen.crypto_assessment.evidence] == ["crypto.kms.mock"]
    assert [f.target for f in frozen.posture_findings] == ["crypto:synthetic:crypto.kms.mock"]

    with pytest.raises(CoreException) as caught:
        build_runtime(deps=deps, posture=_posture())

    assert caught.value.summary.count("crypto:synthetic:crypto.kms.mock") == 1
