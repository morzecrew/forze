"""Unit tests for OIDC signing key providers."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("jwt")

from jwt import InvalidTokenError, PyJWKClientError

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
