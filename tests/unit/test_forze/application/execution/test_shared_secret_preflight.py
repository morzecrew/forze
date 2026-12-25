"""The wiring preflight reports shared-purpose secret reuse wherever the runtime refuses it.

The runtime refuses shared-purpose secrets unconditionally when it is built
(``core.crypto.shared_secret_reused``). The dry-run preflight reads the same frozen deps, so it
must report the same refusal as a finding instead of passing a deployment the runtime refuses.
"""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    COMPATIBLE,
    CryptoEvidence,
    CryptoPolicy,
    CryptoPolicyDepKey,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
    CryptoSecretUse,
)
from forze.application.contracts.deps import DepKey, Deps
from forze.application.execution import (
    DepsRegistry,
    ExecutionContext,
    ExecutionRuntime,
    Exempt,
    ProductionPosture,
    check_wiring,
)
from forze.application.execution.deps import FrozenDepsRegistry
from forze.application.execution.deps.shared_secrets import with_cross_module_secret_sharing
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import CoreException

pytestmark = pytest.mark.unit

CODE = "core.crypto.shared_secret_reused"

# ----------------------- #


class _Settings(BaseModel):
    env: str | None = None


_PRODUCTION = ProductionPosture(settings=_Settings(env="production"), environment="env")
_DEV = ProductionPosture(
    settings=_Settings(env="dev"),
    environment="env",
    non_production=frozenset({"dev"}),
)


class _Reporter:
    def __init__(self, *records: CryptoEvidence) -> None:
        self.records = records

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return self.records


_SHARED = CryptoEvidence(
    component="shared",
    purpose=CryptoPurpose.MAC,
    implementation="app",
    scope=CryptoScope.EXTERNAL_API,
    parameters={"shared_with": "other"},
)

_OTHER_SHARED = CryptoEvidence(
    component="shared",
    purpose=CryptoPurpose.MAC,
    implementation="app",
    scope=CryptoScope.TENANT_STORAGE,
    parameters={"shared_with": "other"},
)


def _frozen(*records: CryptoEvidence, policy: CryptoPolicy | None = None) -> FrozenDepsRegistry:
    plain: dict[Any, Any] = {DepKey[object]("app.reporter"): _Reporter(*records)}

    if policy is not None:
        plain[CryptoPolicyDepKey] = policy

    return DepsRegistry.from_deps(Deps.plain(plain)).freeze()


def _report(frozen: FrozenDepsRegistry, posture: ProductionPosture | None) -> Any:
    registry = OperationRegistry().freeze()

    return check_wiring(registry, lambda: ExecutionContext(deps=frozen.resolve()), posture=posture)


def _crashing_policy() -> CryptoPolicy:
    return CryptoPolicy(
        name="app/1",
        requirements=(
            CryptoRequirement(
                id="mac",
                purpose=CryptoPurpose.MAC,
                scope=CryptoScope.EXTERNAL_API,
                required_parameters={"shared_with": "none"},
            ),
        ),
    )


def _shared_findings(report: Any) -> list[Any]:
    return [finding for finding in report.findings if CODE in finding.rule]


# ....................... #


@pytest.mark.parametrize(
    "posture", [None, _PRODUCTION, _DEV], ids=["no-posture", "production", "dev"]
)
def test_preflight_reports_the_refusal_the_runtime_raises(
    posture: ProductionPosture | None,
) -> None:
    frozen = _frozen(_SHARED)

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=frozen, posture=posture)

    assert caught.value.code == CODE

    report = _report(frozen, posture)

    assert report.ok is False
    assert len(_shared_findings(report)) == 1
    assert _shared_findings(report)[0].target == "crypto:shared_secret:shared"

    with pytest.raises(CoreException) as refused:
        report.raise_if_failed()

    assert refused.value.code == "core.configuration"


@pytest.mark.parametrize("policy", [None, COMPATIBLE], ids=["no-policy", "compatible"])
def test_a_policy_that_does_not_delegate_still_reports_the_refusal(
    policy: CryptoPolicy | None,
) -> None:
    frozen = _frozen(_SHARED, policy=policy)

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=frozen, posture=_PRODUCTION)

    assert caught.value.code == CODE

    report = _report(frozen, _PRODUCTION)

    assert len(_shared_findings(report)) == 1

    with pytest.raises(CoreException):
        report.raise_if_failed()


def test_an_enforcing_policy_without_a_posture_reports_the_refusal() -> None:
    frozen = _frozen(_SHARED, policy=_crashing_policy())

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=frozen, posture=None)

    assert caught.value.code == CODE

    report = _report(frozen, None)

    assert len(_shared_findings(report)) == 1

    with pytest.raises(CoreException):
        report.raise_if_failed()


def test_an_uncovered_shared_record_is_reported_beside_an_enforcing_policy() -> None:
    policy = CryptoPolicy(
        name="app/1",
        requirements=(
            CryptoRequirement(
                id="mac",
                purpose=CryptoPurpose.MAC,
                scope=CryptoScope.EXTERNAL_API,
                required_parameters={"shared_with": "none"},
            ),
        ),
    )
    frozen = _frozen(_SHARED, _OTHER_SHARED, policy=policy)

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=frozen, posture=_PRODUCTION)

    assert caught.value.code == CODE
    assert "crypto:mac:shared" not in caught.value.summary

    report = _report(frozen, _PRODUCTION)

    assert len(_shared_findings(report)) == 1

    with pytest.raises(CoreException):
        report.raise_if_failed()


def test_an_exemption_does_not_disable_the_default_refusal_in_the_preflight() -> None:
    posture = ProductionPosture(
        settings=_Settings(env="production"),
        environment="env",
        exempt=(Exempt(target="crypto:shared_secret:shared", reason="test"),),
    )
    frozen = _frozen(_SHARED)

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=frozen, posture=posture)

    assert caught.value.code == CODE

    report = _report(frozen, posture)

    assert len(_shared_findings(report)) == 1
    assert _shared_findings(report)[0].exemptable is False

    with pytest.raises(CoreException):
        report.raise_if_failed()


def test_a_judged_enforcing_record_is_delegated_not_reported_as_shared_reuse() -> None:
    policy = CryptoPolicy(
        name="app/1",
        requirements=(
            CryptoRequirement(
                id="mac",
                purpose=CryptoPurpose.MAC,
                component_prefix="shared",
                required_parameters={"shared_with": "none"},
            ),
        ),
    )
    frozen = _frozen(_SHARED, policy=policy)

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=frozen, posture=_PRODUCTION)

    assert caught.value.code == "production_posture_refused"

    report = _report(frozen, _PRODUCTION)

    assert _shared_findings(report) == []
    assert [finding.target for finding in report.findings] == ["crypto:mac:shared"]

    with pytest.raises(CoreException):
        report.raise_if_failed()


def test_resolved_deps_carry_the_crypto_assessment() -> None:
    frozen = _frozen(_SHARED)

    assert frozen.resolve().crypto_assessment is not None


class _SecretReporter(_Reporter):
    """A provider that reports evidence and the secrets behind it."""

    def __init__(self, *records: CryptoEvidence, uses: tuple[CryptoSecretUse, ...] = ()) -> None:
        super().__init__(*records)
        self.uses = uses

    def crypto_secret_uses(self) -> tuple[CryptoSecretUse, ...]:
        return self.uses


def _secret_frozen(*reporters: _SecretReporter) -> FrozenDepsRegistry:
    plain: dict[Any, Any] = {
        DepKey[object](f"app.secret{index}"): reporter for index, reporter in enumerate(reporters)
    }

    return DepsRegistry.from_deps(Deps.plain(plain)).freeze()


def _secret_reporter(component: str, purpose: str, secret: bytes) -> _SecretReporter:
    record = CryptoEvidence(
        component=component,
        purpose=CryptoPurpose.MAC,
        implementation="app",
        parameters={"shared_with": "none"},
    )

    return _SecretReporter(
        record,
        uses=(
            CryptoSecretUse(component=component, purpose=purpose, secret=secret, evidence=record),
        ),
    )


def test_secrets_are_compared_across_providers() -> None:
    first = _secret_reporter("first", "purpose-a", b"s")
    second = _secret_reporter("second", "purpose-b", b"s")

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=_secret_frozen(first, second))

    assert caught.value.code == CODE
    assert "first shares its secret with second" in caught.value.summary

    report = _report(_secret_frozen(first, second), None)

    assert [finding.target for finding in _shared_findings(report)] == [
        "crypto:shared_secret:first",
        "crypto:shared_secret:second",
    ]


def test_one_secret_for_one_purpose_across_providers_is_allowed() -> None:
    first = _secret_reporter("first", "purpose", b"s")
    second = _secret_reporter("second", "purpose", b"s")

    ExecutionRuntime(deps=_secret_frozen(first, second))

    assert _shared_findings(_report(_secret_frozen(first, second), None)) == []


def test_a_record_inherits_only_the_sharing_of_its_own_secret() -> None:
    shared = CryptoEvidence(
        component="verify",
        purpose=CryptoPurpose.MAC,
        implementation="app",
        parameters={"shared_with": "none"},
    )
    isolated = CryptoEvidence(
        component="verify",
        purpose=CryptoPurpose.MAC,
        implementation="app",
        parameters={"shared_with": "none"},
    )
    other = CryptoEvidence(
        component="other",
        purpose=CryptoPurpose.MAC,
        implementation="app",
        parameters={"shared_with": "none"},
    )
    verify = _SecretReporter(
        shared,
        isolated,
        uses=(
            CryptoSecretUse(
                component="verify",
                purpose="purpose",
                secret=b"shared",
                evidence=shared,
            ),
            CryptoSecretUse(
                component="verify",
                purpose="purpose",
                secret=b"isolated",
                evidence=isolated,
            ),
        ),
    )
    other_reporter = _SecretReporter(
        other,
        uses=(
            CryptoSecretUse(
                component="other",
                purpose="other-purpose",
                secret=b"shared",
                evidence=other,
            ),
        ),
    )
    frozen = _secret_frozen(verify, other_reporter)
    assessment = frozen.resolve().crypto_assessment

    assert assessment is not None
    assert [
        record.parameters["shared_with"]
        for record in assessment.evidence
        if record.component == "verify"
    ] == ["other", "none"]

    with pytest.raises(CoreException) as caught:
        ExecutionRuntime(deps=frozen)

    assert caught.value.code == CODE


def test_unattached_secret_uses_pair_with_records_in_order() -> None:
    def record(component: str) -> CryptoEvidence:
        return CryptoEvidence(
            component=component,
            purpose=CryptoPurpose.MAC,
            implementation="app",
            parameters={"shared_with": "none"},
        )

    evidence = (
        record("single"),
        record("paired"),
        record("paired"),
        record("many"),
        record("many"),
        record("other-single"),
        record("other-paired"),
        record("other-many"),
    )
    uses = (
        CryptoSecretUse(component="single", purpose="purpose", secret=b"s1"),
        CryptoSecretUse(component="single", purpose="purpose", secret=b"s2"),
        CryptoSecretUse(component="paired", purpose="purpose", secret=b"a"),
        CryptoSecretUse(component="paired", purpose="purpose", secret=b"b"),
        CryptoSecretUse(component="many", purpose="purpose", secret=b"m"),
        CryptoSecretUse(component="other-single", purpose="other", secret=b"s1"),
        CryptoSecretUse(component="other-paired", purpose="other", secret=b"a"),
        CryptoSecretUse(component="other-many", purpose="other", secret=b"m"),
    )
    shared: dict[str, list[str]] = {}

    for item in with_cross_module_secret_sharing(evidence, uses):
        shared.setdefault(item.component, []).append(str(item.parameters["shared_with"]))

    assert shared == {
        "single": ["other-single"],
        "paired": ["other-paired", "none"],
        "many": ["none", "none"],
        "other-single": ["single"],
        "other-paired": ["paired"],
        "other-many": ["many"],
    }
