"""The cookie carrier refuses, loudly, a cookie a browser would drop and a token too large to
ride one.

A browser drops a cookie whose name and value pass 4,096 bytes without telling the server, so
every later request is anonymous. The carrier refuses it with ``configuration`` instead, on the
first login. An ML-DSA access token never rides a cookie, even one that fits: ML-DSA-44 does,
by a few hundred bytes.
"""

from __future__ import annotations

import base64
import json
import secrets
from typing import Any
from uuid import uuid4

import pytest

pytest.importorskip("fastapi")

from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import Response

from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.exceptions import CoreException, ExceptionKind
from forze_fastapi.security import AuthnCookieCarrier
from forze_fastapi.security.cookies import MAX_COOKIE_BYTES
from forze_identity.authn.services import AccessTokenService, LocalAsymmetricSigner, MlDsaSigner
from forze_kits.aggregates.authn import AuthnTokenResponseDTO

pytestmark = pytest.mark.unit

# ----------------------- #

_SIGNATURE_BYTES = {"ML-DSA-44": 2420, "ML-DSA-65": 3309, "ML-DSA-87": 4627}
"""The fixed signature length of each ML-DSA suite."""


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _jws(header: dict[str, Any] | str, signature_bytes: int = 64) -> str:
    """A compact JWS of the shape forze issues, with the full claim set and a random
    signature of *signature_bytes*; the carrier reads only its header."""

    claims = {
        "iss": "forze",
        "aud": "forze",
        "sub": str(uuid4()),
        "iat": 1_767_225_600,
        "exp": 1_767_226_500,
        "tid": str(uuid4()),
        "sid": str(uuid4()),
        "fam": str(uuid4()),
        "pep": 12,
        "amr": ["mfa", "otp", "pwd"],
        "auth_time": 1_767_225_600,
    }
    head = header if isinstance(header, str) else json.dumps(header, separators=(",", ":"))

    return ".".join(
        (
            _b64(head.encode()),
            _b64(json.dumps(claims, separators=(",", ":")).encode()),
            _b64(secrets.token_bytes(signature_bytes)),
        )
    )


def _ml_dsa(suite: str) -> str:
    return _jws({"alg": suite, "typ": "JWT", "kid": "m1"}, _SIGNATURE_BYTES[suite])


def _refusal(carrier: AuthnCookieCarrier, tokens: AuthnTokenResponseDTO) -> CoreException:
    response = Response()

    with pytest.raises(CoreException) as caught:
        carrier.apply(response, tokens)

    # Refused before either cookie is set: the response carries neither.
    assert response.headers.getlist("set-cookie") == []
    assert caught.value.kind is ExceptionKind.CONFIGURATION

    return caught.value


def _set_cookies(carrier: AuthnCookieCarrier, tokens: AuthnTokenResponseDTO) -> list[str]:
    response = Response()
    carrier.apply(response, tokens)

    return response.headers.getlist("set-cookie")


# ....................... #


class TestCookieSize:
    def test_the_limit_is_4096_bytes(self) -> None:
        assert MAX_COOKIE_BYTES == 4096

    @pytest.mark.parametrize("field", ["access_token", "refresh_token"])
    def test_a_name_and_value_of_4096_bytes_are_set(self, field: str) -> None:
        carrier = AuthnCookieCarrier(secure=False)
        name = carrier.access_cookie if field == "access_token" else carrier.refresh_cookie
        value = "v" * (4096 - len(name))

        cookies = _set_cookies(carrier, AuthnTokenResponseDTO(**{field: value}))

        assert any(c.startswith(f"{name}={value};") for c in cookies)

    @pytest.mark.parametrize("field", ["access_token", "refresh_token"])
    def test_a_name_and_value_of_4097_bytes_are_refused(self, field: str) -> None:
        carrier = AuthnCookieCarrier(secure=False)
        name = carrier.access_cookie if field == "access_token" else carrier.refresh_cookie
        value = "v" * (4097 - len(name))

        error = _refusal(carrier, AuthnTokenResponseDTO(**{field: value}))

        assert error.code == "authn_cookie_too_large"
        assert name in error.summary
        assert value not in str(error) and value not in repr(error.details)

    def test_the_name_counts_toward_the_limit(self) -> None:
        carrier = AuthnCookieCarrier(secure=False, refresh_cookie="r" * 100)
        value = "v" * (4096 - 99)

        error = _refusal(carrier, AuthnTokenResponseDTO(refresh_token=value))

        assert error.code == "authn_cookie_too_large"

    def test_a_large_refresh_cookie_refuses_the_access_cookie_too(self) -> None:
        carrier = AuthnCookieCarrier(secure=False)

        error = _refusal(
            carrier, AuthnTokenResponseDTO(access_token="a-1", refresh_token="r" * 4096)
        )

        assert carrier.refresh_cookie in error.summary


class TestAccessCookieSuite:
    @pytest.mark.parametrize("suite", ["ML-DSA-44", "ML-DSA-65", "ML-DSA-87"])
    def test_an_ml_dsa_access_token_is_refused(self, suite: str) -> None:
        token = _ml_dsa(suite)

        error = _refusal(AuthnCookieCarrier(secure=False), AuthnTokenResponseDTO(access_token=token))

        assert error.code == "authn_cookie_suite_refused"
        assert "forze_access" in error.summary
        assert token not in str(error)

    def test_an_ml_dsa_44_token_fits_the_size_limit_and_is_still_refused(self) -> None:
        token = _ml_dsa("ML-DSA-44")
        assert len("forze_access") + len(token) <= MAX_COOKIE_BYTES

        error = _refusal(AuthnCookieCarrier(secure=False), AuthnTokenResponseDTO(access_token=token))

        assert error.code == "authn_cookie_suite_refused"

    @pytest.mark.parametrize("parameter_set", ["ml-dsa-44", "ml-dsa-65"])
    async def test_a_token_ml_dsa_signer_issued_is_refused(self, parameter_set: Any) -> None:
        signer = MlDsaSigner(signing_key=MlDsaSigningKey.generate(parameter_set), kid="m1")
        token = await AccessTokenService(signer=signer).issue_token(principal_id=uuid4())

        error = _refusal(AuthnCookieCarrier(secure=False), AuthnTokenResponseDTO(access_token=token))

        assert error.code == "authn_cookie_suite_refused"

    async def test_a_classical_token_forze_issued_is_set(self) -> None:
        service = AccessTokenService(
            signer=LocalAsymmetricSigner(
                private_key=ec.generate_private_key(ec.SECP256R1()), algorithm="ES256", kid="k1"
            )
        )
        token = await service.issue_token(principal_id=uuid4(), session_id=uuid4())

        cookies = _set_cookies(
            AuthnCookieCarrier(secure=False), AuthnTokenResponseDTO(access_token=token)
        )

        assert any(c.startswith(f"forze_access={token};") for c in cookies)

    @pytest.mark.parametrize(
        "header",
        [
            pytest.param('{"typ":"JWT"}', id="no-alg"),
            pytest.param('{"alg":["ML-DSA-65"]}', id="list-alg"),
            pytest.param('["ES256"]', id="not-an-object"),
            pytest.param("not json", id="not-json"),
        ],
    )
    def test_a_three_segment_value_whose_header_cannot_be_read_is_refused(
        self, header: str
    ) -> None:
        error = _refusal(
            AuthnCookieCarrier(secure=False), AuthnTokenResponseDTO(access_token=_jws(header))
        )

        assert error.code == "authn_cookie_suite_refused"

    @pytest.mark.parametrize("value", ["a.b.c", "!!.e30.sig", "é.e30.sig"])
    def test_a_three_segment_value_that_is_not_base64url_is_refused(self, value: str) -> None:
        error = _refusal(
            AuthnCookieCarrier(secure=False), AuthnTokenResponseDTO(access_token=value)
        )

        assert error.code == "authn_cookie_suite_refused"

    @pytest.mark.parametrize(
        "value",
        ["opaque-session-id", secrets.token_urlsafe(32), "a.b"],
        ids=["word", "random-id", "two-segments"],
    )
    def test_a_value_that_is_not_a_compact_jws_is_judged_by_size_alone(self, value: str) -> None:
        cookies = _set_cookies(
            AuthnCookieCarrier(secure=False), AuthnTokenResponseDTO(access_token=value)
        )

        assert any(c.startswith(f"forze_access={value};") for c in cookies)

    def test_the_refresh_cookie_is_not_read_as_a_token(self) -> None:
        # An opaque refresh token is never a JWS; whatever its shape, only its size counts.
        cookies = _set_cookies(
            AuthnCookieCarrier(secure=False),
            AuthnTokenResponseDTO(refresh_token=_ml_dsa("ML-DSA-44")),
        )

        assert any(c.startswith("forze_refresh=") for c in cookies)
