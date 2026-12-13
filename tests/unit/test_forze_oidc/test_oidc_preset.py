"""Tests for :class:`OidcIdpPreset` and :class:`ConfigurableOidcIdpVerifier`."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.authn import AuthnSpec
from forze.application.contracts.crypto import (
    PQ_STANDARD,
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
    assess,
)
from forze.application.execution import DepsRegistry
from forze.base.exceptions import CoreException, ExceptionKind
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    ConfigurableDeterministicUuidResolver,
)
from forze_identity.oidc import (
    ConfigurableOidcIdpVerifier,
    OidcIdpPreset,
    OidcTokenVerifier,
)

pytestmark = pytest.mark.unit


def _spec() -> AuthnSpec:
    return AuthnSpec(name="api", enabled_methods=frozenset({"token"}))


def test_configurable_oidc_idp_verifier_builds_token_verifier() -> None:
    preset = OidcIdpPreset(
        issuer="https://issuer.example",
        jwks_uri="https://issuer.example/jwks",
        audience="app",
    )
    factory = ConfigurableOidcIdpVerifier(preset=preset)

    verifier = factory(MagicMock(), _spec())

    assert isinstance(verifier, OidcTokenVerifier)


def test_verifier_and_jwks_provider_built_once_and_reused() -> None:
    """The verifier (and its JWKS key provider) must be reused across calls under one scope
    guard, so the JWKS cache spans requests instead of re-fetching per verification
    (amplifier)."""

    preset = OidcIdpPreset(
        issuer="https://issuer.example",
        jwks_uri="https://issuer.example/jwks",
        audience="app",
    )
    factory = ConfigurableOidcIdpVerifier(preset=preset)

    ctx = MagicMock()
    first = factory(ctx, _spec())
    second = factory(ctx, _spec())

    assert first is second  # same verifier instance
    assert first.key_provider is second.key_provider  # same (caching) JWKS provider


def test_require_nonce_plumbed_from_preset() -> None:
    preset = OidcIdpPreset(
        issuer="https://issuer.example",
        jwks_uri="https://issuer.example/jwks",
        audience="app",
        require_nonce=True,
    )
    verifier = ConfigurableOidcIdpVerifier(preset=preset)(MagicMock(), _spec())

    assert isinstance(verifier, OidcTokenVerifier)
    assert verifier.require_nonce is True


def test_require_nonce_defaults_false() -> None:
    preset = OidcIdpPreset(
        issuer="https://issuer.example",
        jwks_uri="https://issuer.example/jwks",
        audience="app",
    )
    verifier = ConfigurableOidcIdpVerifier(preset=preset)(MagicMock(), _spec())

    assert verifier.require_nonce is False


@pytest.mark.parametrize("jwks_uri", ["http://idp.example/jwks", "jwks.json"])
def test_preset_jwks_uri_must_be_https(jwks_uri: str) -> None:
    with pytest.raises(CoreException) as ei:
        OidcIdpPreset(issuer="https://issuer.example", jwks_uri=jwks_uri, audience="app")

    assert ei.value.kind is ExceptionKind.CONFIGURATION


def test_preset_accepts_loopback_http_jwks_uri() -> None:
    preset = OidcIdpPreset(
        issuer="http://localhost:8080",
        jwks_uri="http://localhost:8080/jwks",
        audience="app",
    )

    assert preset.jwks_uri == "http://localhost:8080/jwks"


# ....................... #


class TestAllowedEndpointHosts:
    def test_a_configured_jwks_uri_on_an_allowed_host_builds(self) -> None:
        preset = OidcIdpPreset(
            issuer="https://issuer.example",
            jwks_uri="https://keys.example/jwks",
            audience="app",
            allowed_endpoint_hosts=("issuer.example", "Keys.Example"),
        )

        assert preset.allowed_endpoint_hosts == frozenset({"issuer.example", "keys.example"})

    def test_a_configured_jwks_uri_outside_them_is_refused(self) -> None:
        with pytest.raises(CoreException) as caught:
            OidcIdpPreset(
                issuer="https://issuer.example",
                jwks_uri="https://keys.example/jwks",
                audience="app",
                allowed_endpoint_hosts={"issuer.example"},
            )

        assert caught.value.kind is ExceptionKind.CONFIGURATION
        assert "jwks_uri" in caught.value.summary

    def test_a_host_and_port_name_the_host_alone(self) -> None:
        preset = OidcIdpPreset(
            issuer="https://issuer.example",
            jwks_uri="https://issuer.example:8443/jwks",
            audience="app",
            allowed_endpoint_hosts={"issuer.example"},
        )

        assert preset.jwks_uri == "https://issuer.example:8443/jwks"

    def test_a_subdomain_of_an_allowed_host_is_another_host(self) -> None:
        with pytest.raises(CoreException):
            OidcIdpPreset(
                issuer="https://issuer.example",
                jwks_uri="https://evil.issuer.example/jwks",
                audience="app",
                allowed_endpoint_hosts={"issuer.example"},
            )

    @pytest.mark.parametrize("hosts", ["issuer.example", [1], [""]])
    def test_hosts_that_are_not_a_collection_of_names_are_refused(self, hosts: object) -> None:
        with pytest.raises(CoreException) as caught:
            OidcIdpPreset(
                issuer="https://issuer.example",
                jwks_uri="https://issuer.example/jwks",
                audience="app",
                allowed_endpoint_hosts=hosts,  # type: ignore[arg-type]
            )

        assert caught.value.kind is ExceptionKind.CONFIGURATION


# ....................... #

_ISSUER = "https://issuer.example"


def _preset(**fields: object) -> OidcIdpPreset:
    return OidcIdpPreset(
        issuer=_ISSUER,
        jwks_uri=f"{_ISSUER}/jwks",
        audience="app",
        **fields,  # type: ignore[arg-type]
    )


def _statuses(
    factory: ConfigurableOidcIdpVerifier, requirement: CryptoRequirement
) -> set[tuple[str, str]]:
    policy = CryptoPolicy(name="app/1", requirements=(requirement,))
    assessment = assess(policy, factory.crypto_evidence(), now=datetime.now(UTC))

    return {(f.status, f.reason) for f in assessment.findings}


_RS256_LEGACY = CryptoRequirement(
    id="signature",
    purpose=CryptoPurpose.SIGNATURE,
    permitted_suites=frozenset({SuiteId("jws/ml-dsa-65")}),
    legacy_suites=frozenset({SuiteId("jws/rs256")}),
    legacy_allowed_until=datetime(2099, 1, 1, tzinfo=UTC),
    owner="identity",
)


class TestCryptoEvidence:
    def test_an_rs256_verifier_reads_legacy_once_its_hosts_are_bounded(self) -> None:
        bounded = ConfigurableOidcIdpVerifier(
            preset=_preset(allowed_endpoint_hosts={"issuer.example"})
        )
        (record,) = bounded.crypto_evidence()

        assert (record.component, record.purpose, record.configured_suite) == (
            f"oidc.{_ISSUER}",
            CryptoPurpose.SIGNATURE,
            "jws/rs256",
        )
        assert record.limitations == frozenset()
        assert _statuses(bounded, _RS256_LEGACY) == {("pass", "legacy_until")}

        (signature,) = [r for r in PQ_STANDARD.requirements if r.id == "signature"]

        assert _statuses(bounded, signature) == {("fail", "property_missing")}

    def test_without_an_endpoint_allowlist_it_reads_unknown(self) -> None:
        unbounded = ConfigurableOidcIdpVerifier(preset=_preset())

        assert [r.limitations for r in unbounded.crypto_evidence()] == [frozenset({"not_enforced"})]
        assert {status for status, _ in _statuses(unbounded, _RS256_LEGACY)} == {"unknown"}

    def test_each_algorithm_reports_and_an_hmac_one_hides_its_key(self) -> None:
        factory = ConfigurableOidcIdpVerifier(
            preset=_preset(
                algorithms=("ML-DSA-65", "PS256", "HS256"),
                allowed_endpoint_hosts={"issuer.example"},
            )
        )

        assert [
            (r.purpose, r.configured_suite, r.parameters["algorithm"], r.limitations)
            for r in factory.crypto_evidence()
        ] == [
            (CryptoPurpose.SIGNATURE, "jws/ml-dsa-65", "jws/ml-dsa-65", frozenset()),
            (CryptoPurpose.SIGNATURE, None, "jws/ps256", frozenset()),
            (CryptoPurpose.MAC, None, "jws/hs256", frozenset({"unobservable"})),
        ]

    def test_a_list_changed_after_the_preset_is_built_changes_neither_records_nor_verifier(
        self,
    ) -> None:
        algorithms = ["RS256", "ES256"]
        factory = ConfigurableOidcIdpVerifier(preset=_preset(algorithms=algorithms))
        algorithms.remove("ES256")
        verifier = factory(MagicMock(), _spec())

        assert isinstance(verifier, OidcTokenVerifier)
        assert tuple(verifier.algorithms) == ("RS256", "ES256")
        assert [r.parameters["algorithm"] for r in factory.crypto_evidence()] == [
            "jws/rs256",
            "jws/es256",
        ]

    def test_the_authn_module_reports_its_records_in_place_of_a_presence_record(self) -> None:
        module = AuthnDepsModule(
            kernel=AuthnKernelConfig(),
            authn={"api": frozenset({"token"})},
            token_verifiers={"api": ConfigurableOidcIdpVerifier(preset=_preset())},
            resolvers={"api": ConfigurableDeterministicUuidResolver()},
            eligibility="allow_all",
        )
        frozen = DepsRegistry.from_modules(module).freeze()

        assert frozen.crypto_assessment is not None

        components = [r.component for r in frozen.crypto_assessment.evidence]

        assert f"oidc.{_ISSUER}" in components
        assert "authn.access_token.verify:api" not in components
