"""Unit tests for OIDC signing key providers."""

from __future__ import annotations

import io
import json
import threading
import time
import tomllib
import urllib.request
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import attrs
import pytest

pytest.importorskip("jwt")

import jwt
from cryptography.hazmat.primitives.asymmetric import ec
from jwt import InvalidTokenError, PyJWKClient, PyJWKClientConnectionError, PyJWKClientError
from jwt.algorithms import ECAlgorithm
from packaging.requirements import Requirement
from packaging.version import Version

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


class TestJwksCacheBound:
    @pytest.mark.parametrize(
        "ttl", [timedelta(minutes=5, seconds=1), timedelta(hours=1), timedelta(days=30)]
    )
    def test_a_cache_ttl_over_five_minutes_is_refused(self, ttl: timedelta) -> None:
        with pytest.raises(CoreException) as caught:
            JwksKeyProvider(jwks_uri="https://issuer.example/jwks", cache_ttl=ttl)

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    @pytest.mark.parametrize("ttl", [timedelta(0), timedelta(milliseconds=999)])
    def test_a_cache_ttl_under_one_second_is_refused(self, ttl: timedelta) -> None:
        with pytest.raises(CoreException) as caught:
            JwksKeyProvider(jwks_uri="https://issuer.example/jwks", cache_ttl=ttl)

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    @pytest.mark.parametrize("ttl", [timedelta(seconds=1), timedelta(minutes=5)])
    def test_a_cache_ttl_within_the_bound_builds(self, ttl: timedelta) -> None:
        provider = JwksKeyProvider(jwks_uri="https://issuer.example/jwks", cache_ttl=ttl)

        assert provider.cache_ttl == ttl


class TestJwksKeyRemoval:
    @pytest.mark.parametrize("ttl", [60, 300])
    def test_key_removed_from_the_jwks_is_refused_after_cache_ttl(
        self, monkeypatch: pytest.MonkeyPatch, ttl: int
    ) -> None:
        now = [1_000.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])

        old, new = ec.generate_private_key(ec.SECP256R1()), ec.generate_private_key(ec.SECP256R1())
        published = {"keys": [_jwk(old, "old")]}
        monkeypatch.setattr(PyJWKClient, "fetch_data", lambda self: published)

        token = jwt.encode({"sub": "s"}, old, algorithm="ES256", headers={"kid": "old"})
        provider = JwksKeyProvider(
            jwks_uri="https://issuer.example/jwks", cache_ttl=timedelta(seconds=ttl)
        )

        key = provider.get_signing_key(token)
        assert key.public_numbers() == old.public_key().public_numbers()

        published["keys"] = [_jwk(new, "new")]
        now[0] += ttl - 1
        assert provider.get_signing_key(token) is not None  # still within the bound
        now[0] += 2

        with pytest.raises(CoreException) as ei:
            provider.get_signing_key(token)

        assert ei.value.code == "invalid_oidc_signing_key"

    @pytest.mark.parametrize("cache_keys", [True, False])
    def test_cache_keys_is_deprecated(self, cache_keys: bool) -> None:
        with pytest.warns(DeprecationWarning, match="cache_keys"):
            JwksKeyProvider(jwks_uri="https://issuer.example/jwks", cache_keys=cache_keys)


class _Endpoint:
    """A JWKS endpoint double: serves its keys while up, and counts fetch attempts."""

    def __init__(self, keys: list[dict[str, str]]) -> None:
        self.keys = keys
        self.up = True
        self.fetches = 0

    def fetch(self) -> dict[str, list[dict[str, str]]]:
        self.fetches += 1

        if not self.up:
            raise PyJWKClientConnectionError("unreachable")

        return {"keys": self.keys}


class TestJwksFetchFailure:
    @pytest.fixture
    def now(self, monkeypatch: pytest.MonkeyPatch) -> list[float]:
        now = [1_000.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])
        return now

    @pytest.fixture
    def key(self) -> ec.EllipticCurvePrivateKey:
        return ec.generate_private_key(ec.SECP256R1())

    @pytest.fixture
    def endpoint(self, monkeypatch: pytest.MonkeyPatch, key: ec.EllipticCurvePrivateKey) -> _Endpoint:
        endpoint = _Endpoint([_jwk(key, "k1")])
        monkeypatch.setattr(PyJWKClient, "fetch_data", lambda self: endpoint.fetch())
        return endpoint

    @staticmethod
    def _token(key: ec.EllipticCurvePrivateKey, kid: str = "k1") -> str:
        return jwt.encode({"sub": "s"}, key, algorithm="ES256", headers={"kid": kid})

    @staticmethod
    def _refused(provider: JwksKeyProvider, token: str) -> None:
        with pytest.raises(CoreException) as ei:
            provider.get_signing_key(token)

        assert ei.value.code == "invalid_oidc_signing_key"

    @pytest.mark.parametrize(("ttl", "window"), [(300, 30), (10, 10)])
    def test_an_unreachable_jwks_is_retried_once_per_window(
        self,
        now: list[float],
        endpoint: _Endpoint,
        key: ec.EllipticCurvePrivateKey,
        ttl: int,
        window: int,
    ) -> None:
        provider = JwksKeyProvider(
            jwks_uri="https://issuer.example/jwks", cache_ttl=timedelta(seconds=ttl)
        )
        endpoint.up = False

        for _ in range(5):
            self._refused(provider, self._token(key))

        now[0] += window - 1
        self._refused(provider, self._token(key))
        assert endpoint.fetches == 1

        endpoint.up = True
        now[0] += 2

        assert provider.get_signing_key(self._token(key)) is not None
        assert endpoint.fetches == 2

    def test_an_expired_key_set_is_not_served_while_the_jwks_is_unreachable(
        self, now: list[float], endpoint: _Endpoint, key: ec.EllipticCurvePrivateKey
    ) -> None:
        provider = JwksKeyProvider(
            jwks_uri="https://issuer.example/jwks", cache_ttl=timedelta(seconds=60)
        )
        provider.get_signing_key(self._token(key))

        endpoint.up = False
        now[0] += 61

        for _ in range(5):
            self._refused(provider, self._token(key))

        assert endpoint.fetches == 2

        endpoint.up = True
        now[0] += 31

        assert provider.get_signing_key(self._token(key)) is not None
        assert endpoint.fetches == 3

    def test_a_failed_refresh_leaves_the_cached_key_set_serving(
        self, now: list[float], endpoint: _Endpoint, key: ec.EllipticCurvePrivateKey
    ) -> None:
        provider = JwksKeyProvider(
            jwks_uri="https://issuer.example/jwks", cache_ttl=timedelta(seconds=60)
        )
        provider.get_signing_key(self._token(key))

        endpoint.up = False
        self._refused(provider, self._token(key, kid="unknown"))
        now[0] += 10

        assert provider.get_signing_key(self._token(key)) is not None
        assert endpoint.fetches == 2

    @pytest.mark.parametrize("body", [b"<html>", b"[]", b'{"keys": []}'], ids=["html", "list", "empty"])
    def test_a_body_that_is_no_key_set_is_refused_and_retried_later(
        self,
        now: list[float],
        monkeypatch: pytest.MonkeyPatch,
        key: ec.EllipticCurvePrivateKey,
        body: bytes,
    ) -> None:
        opened: list[str] = []

        class _Opener:
            def open(self, request: urllib.request.Request, timeout: float) -> io.BytesIO:
                _ = timeout
                opened.append(request.full_url)
                return io.BytesIO(body)

        monkeypatch.setattr(urllib.request, "build_opener", lambda *handlers: _Opener())
        provider = JwksKeyProvider(jwks_uri="https://issuer.example/jwks")

        for _ in range(3):
            self._refused(provider, self._token(key))

        assert opened == ["https://issuer.example/jwks"]


class TestJwksRedirect:
    """The key set is fetched from the JWKS URI alone."""

    def test_a_redirect_from_the_jwks_uri_is_not_followed(self) -> None:
        key = ec.generate_private_key(ec.SECP256R1())
        body = json.dumps({"keys": [_jwk(key, "k1")]}).encode()
        seen: list[str] = []

        class Elsewhere(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                seen.append(self.path)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:
                return None

        elsewhere = ThreadingHTTPServer(("127.0.0.1", 0), Elsewhere)

        class Redirect(Elsewhere):
            def do_GET(self) -> None:
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{elsewhere.server_port}/jwks")
                self.send_header("Content-Length", "0")
                self.end_headers()

        redirect = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
        servers = (elsewhere, redirect)

        for server in servers:
            threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            provider = JwksKeyProvider(jwks_uri=f"http://127.0.0.1:{redirect.server_port}/jwks")
            token = jwt.encode({"sub": "s"}, key, algorithm="ES256", headers={"kid": "k1"})

            with pytest.raises(CoreException) as caught:
                provider.get_signing_key(token)

        finally:
            for server in servers:
                server.shutdown()
                server.server_close()

        assert caught.value.code == "invalid_oidc_signing_key"
        assert isinstance(caught.value.__cause__, PyJWKClientConnectionError)
        assert seen == []

    def test_every_extra_that_brings_pyjwt_needs_the_release_the_suite_runs_on(
        self,
    ) -> None:
        # 2.15 is the earliest release whose key-set client refuses a redirect and on which
        # this suite passes whole.
        pyproject = Path(__file__).resolve().parents[3] / "pyproject.toml"
        project = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]
        groups = [project["dependencies"], *project["optional-dependencies"].values()]
        specifiers = [
            requirement.specifier
            for group in groups
            for requirement in map(Requirement, group)
            if requirement.name == "pyjwt"
        ]

        floor = Version("2.15.0")

        assert specifiers
        # A lower bound at the floor or above, so no exclusion can leave an older release in.
        assert all(
            any(
                clause.operator in (">=", ">", "==", "~=") and Version(clause.version) >= floor
                for clause in specifier
            )
            for specifier in specifiers
        )
