"""Unit tests for OIDC signing key providers."""

from __future__ import annotations

import json
import time
from datetime import timedelta
from unittest.mock import MagicMock, patch

import attrs
import pytest

pytest.importorskip("jwt")

import jwt
from cryptography.hazmat.primitives.asymmetric import ec
from jwt import InvalidTokenError, PyJWKClient, PyJWKClientError
from jwt.algorithms import ECAlgorithm

from forze.base.exceptions import CoreException, ExceptionKind
from forze_identity.oidc.keys import JwksKeyProvider, StaticKeyProvider

# ----------------------- #


class TestStaticKeyProvider:
    def test_returns_configured_key(self) -> None:
        provider = StaticKeyProvider(key=b"secret")
        assert provider.get_signing_key("any.jwt.token") == b"secret"


class TestJwksKeyProvider:
    def test_lazy_client_and_resolves_key(self) -> None:
        provider = JwksKeyProvider(jwks_uri="https://issuer.example/jwks")
        mock_client = MagicMock()
        signing = MagicMock()
        signing.key = b"rsa-key"
        mock_client.get_signing_key_from_jwt.return_value = signing

        with patch.object(provider, "_require_client", return_value=mock_client):
            assert provider.get_signing_key("header.payload.sig") == b"rsa-key"

        mock_client.get_signing_key_from_jwt.assert_called_once_with("header.payload.sig")

    def test_maps_jwks_client_error_to_authentication(self) -> None:
        provider = JwksKeyProvider(jwks_uri="https://issuer.example/jwks")
        mock_client = MagicMock()
        mock_client.get_signing_key_from_jwt.side_effect = PyJWKClientError("network")

        with patch.object(provider, "_require_client", return_value=mock_client):
            with pytest.raises(CoreException, match="signing key") as exc_info:
                provider.get_signing_key("bad")

        assert exc_info.value.code == "invalid_oidc_signing_key"

    def test_maps_invalid_token_to_authentication(self) -> None:
        provider = JwksKeyProvider(jwks_uri="https://issuer.example/jwks")
        mock_client = MagicMock()
        mock_client.get_signing_key_from_jwt.side_effect = InvalidTokenError("malformed")

        with patch.object(provider, "_require_client", return_value=mock_client):
            with pytest.raises(CoreException, match="signing key"):
                provider.get_signing_key("not-a-jwt")


_NOT_HTTPS = ("http://idp.example/jwks", "ftp://idp.example/jwks", "/jwks", "https:///jwks")
_HTTPS_OR_LOOPBACK = (
    "https://idp.example/jwks",
    "http://localhost:8080/jwks",
    "http://127.0.0.1/jwks",
    "http://[::1]/jwks",
)


class TestJwksUri:
    @pytest.mark.parametrize("uri", _NOT_HTTPS)
    def test_jwks_uri_must_be_https(self, uri: str) -> None:
        with pytest.raises(CoreException) as ei:
            JwksKeyProvider(jwks_uri=uri)

        assert ei.value.kind is ExceptionKind.CONFIGURATION

    @pytest.mark.parametrize("uri", _HTTPS_OR_LOOPBACK)
    def test_https_or_loopback_http_is_accepted(self, uri: str) -> None:
        assert JwksKeyProvider(jwks_uri=uri).jwks_uri == uri

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("jwks_uri", "http://idp.example/jwks"),
            ("cache_ttl", timedelta(days=30)),
            ("timeout", timedelta(0)),
        ],
    )
    def test_validated_fields_cannot_be_reassigned(self, field: str, value: object) -> None:
        provider = JwksKeyProvider(jwks_uri="https://idp.example/jwks")

        with pytest.raises(attrs.exceptions.FrozenAttributeError):
            setattr(provider, field, value)


def _jwk(key: ec.EllipticCurvePrivateKey, kid: str) -> dict[str, str]:
    return {**json.loads(ECAlgorithm.to_jwk(key.public_key())), "kid": kid, "use": "sig"}


class TestJwksKeyRemoval:
    def test_key_removed_from_the_jwks_is_refused_after_cache_ttl(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        now = [1_000.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])

        old, new = ec.generate_private_key(ec.SECP256R1()), ec.generate_private_key(ec.SECP256R1())
        published = {"keys": [_jwk(old, "old")]}
        monkeypatch.setattr(PyJWKClient, "fetch_data", lambda self: published)

        token = jwt.encode({"sub": "s"}, old, algorithm="ES256", headers={"kid": "old"})
        provider = JwksKeyProvider(
            jwks_uri="https://issuer.example/jwks", cache_ttl=timedelta(seconds=60)
        )

        key = provider.get_signing_key(token)
        assert key.public_numbers() == old.public_key().public_numbers()

        published["keys"] = [_jwk(new, "new")]
        now[0] += 61

        with pytest.raises(CoreException) as ei:
            provider.get_signing_key(token)

        assert ei.value.code == "invalid_oidc_signing_key"

    @pytest.mark.parametrize("cache_keys", [True, False])
    def test_cache_keys_is_deprecated(self, cache_keys: bool) -> None:
        with pytest.warns(DeprecationWarning, match="cache_keys"):
            JwksKeyProvider(jwks_uri="https://issuer.example/jwks", cache_keys=cache_keys)
