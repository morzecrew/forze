"""Tests for :class:`OidcIdpPreset` and :class:`ConfigurableOidcIdpVerifier`."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from forze.application.contracts.authn import AuthnSpec
from forze.base.exceptions import CoreException, ExceptionKind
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
