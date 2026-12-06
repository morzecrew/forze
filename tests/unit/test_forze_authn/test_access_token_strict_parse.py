"""Every access token is parsed strictly before its signature is checked.

The parse caps the size, takes ASCII only, three canonical base64url segments, a header of
``alg``, ``typ`` and ``kid`` alone, and JSON objects without a repeated member. Each refusal is
the one ``invalid_access_token`` error with one message, so a client cannot tell the checks
apart. The tokens below are signed over exactly their bytes, so where a test expects a
refusal, the parse is what refuses.
"""

from __future__ import annotations

import asyncio
import base64
import functools
import hashlib
import hmac
import json
from collections.abc import Callable
from typing import Any
from uuid import uuid4

import pytest
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, padding, rsa
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from forze.application.contracts.authn import AuthnContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import utcnow
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    LocalAsymmetricSigner,
)
from forze_identity.authn.services import access_token as access_token_module

pytestmark = pytest.mark.unit

# ----------------------- #

_SECRET = b"s" * 32
_CFG = AccessTokenConfig(issuer="it", audience="api")


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _claims(**extra: Any) -> dict[str, Any]:
    now = int(utcnow().timestamp())
    return {"iss": "it", "aud": "api", "sub": str(uuid4()), "iat": now, "exp": now + 600, **extra}


def _json(value: dict[str, Any] | str) -> bytes:
    """*value* as JSON; a string is taken as JSON already written, to spell what ``dumps``
    cannot (a repeated member)."""

    return value.encode() if isinstance(value, str) else json.dumps(value).encode()


def _hs256(header: dict[str, Any] | str, payload: dict[str, Any] | str) -> str:
    """An HS256 compact JWS over exactly these header and payload bytes, signed with the
    service's secret."""

    signing_input = f"{_b64(_json(header))}.{_b64(_json(payload))}"
    signature = hmac.new(_SECRET, signing_input.encode(), hashlib.sha256).digest()

    return f"{signing_input}.{_b64(signature)}"


def _hs256_service(**config: Any) -> AccessTokenService:
    return AccessTokenService(
        signer=Hs256Signer(secret=_SECRET),
        config=AccessTokenConfig(issuer="it", audience="api", **config),
    )


async def _refusal(service: AccessTokenService, token: str) -> CoreException:
    with pytest.raises(CoreException) as caught:
        await service.verify_token(token)

    return caught.value


async def _refused(service: AccessTokenService, token: str) -> None:
    """*token* is refused as an invalid access token, with the one message every refusal has."""

    error = await _refusal(service, token)

    assert error.kind is ExceptionKind.AUTHENTICATION
    assert error.code == "invalid_access_token"
    assert error.summary == "Invalid access token"


# ....................... #


class TestTheParseRefuses:
    async def test_a_well_formed_token_passes(self) -> None:
        claims = await _hs256_service().verify_token(
            _hs256({"alg": "HS256", "typ": "JWT"}, _claims())
        )

        assert claims["iss"] == "it"

    async def test_a_token_longer_than_max_token_bytes(self) -> None:
        token = _hs256({"alg": "HS256", "typ": "JWT"}, _claims())

        assert (await _hs256_service(max_token_bytes=len(token)).verify_token(token))["iss"] == "it"
        await _refused(_hs256_service(max_token_bytes=len(token) - 1), token)

    async def test_the_default_cap_is_8192_bytes(self) -> None:
        assert AccessTokenConfig().max_token_bytes == 8192

        token = _hs256({"alg": "HS256", "typ": "JWT"}, _claims(pad="x" * 6200))
        assert len(token) > 8192

        await _refused(_hs256_service(), token)

    @pytest.mark.parametrize(
        "token",
        [
            "\ud800.a.b",
            pytest.param("é", id="latin"),
        ],
    )
    async def test_a_token_that_is_not_ascii(self, token: str) -> None:
        await _refused(_hs256_service(), token)

    @pytest.mark.parametrize("segment", [0, 1, 2])
    @pytest.mark.parametrize("char", ["\udfff", "é", "​"])
    async def test_a_non_ascii_character_inside_a_segment(self, segment: int, char: str) -> None:
        parts = _hs256({"alg": "HS256", "typ": "JWT"}, _claims()).split(".")
        parts[segment] = parts[segment][:4] + char + parts[segment][4:]

        await _refused(_hs256_service(), ".".join(parts))

    async def test_a_refused_size_or_character_is_never_hashed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _no_hash(*_: object) -> object:
            raise AssertionError("hashed before the size and character check")

        monkeypatch.setattr(access_token_module.hashlib, "sha256", _no_hash)
        service = _hs256_service(max_token_bytes=64)

        await _refused(service, "\ud800.a.b")
        await _refused(service, "a" * 30 + "." + "b" * 30 + "." + "c" * 30)

    @pytest.mark.parametrize(
        "shape",
        [
            pytest.param(lambda h, p, s: f"{h}.{p}", id="two-segments"),
            pytest.param(lambda h, p, s: f"{h}.{p}.{s}.{s}", id="four-segments"),
            pytest.param(lambda h, p, s: f"{h}.{p}.", id="empty-signature"),
            pytest.param(lambda h, p, s: f".{p}.{s}", id="empty-header"),
            pytest.param(lambda h, p, s: f"{h}..{s}", id="empty-payload"),
            pytest.param(lambda h, p, s: f"{h}.{p}.{s}=", id="padded-signature"),
            pytest.param(lambda h, p, s: f"{h}.{p}.{s}==", id="double-padded-signature"),
            pytest.param(lambda h, p, s: f"{h}.{p}.{s[:5]}!{s[5:]}", id="junk-in-signature"),
            pytest.param(lambda h, p, s: f"{h}.{p}.{s[:5]} {s[5:]}", id="space-in-signature"),
            pytest.param(lambda h, p, s: f"{h}.{p}.{s[:5]}+{s[6:]}", id="standard-alphabet"),
            # 32 signature bytes spell 43 characters; two more make 45, which no bytes spell.
            pytest.param(lambda h, p, s: f"{h}.{p}.{s}AA", id="length-one-mod-four"),
        ],
    )
    async def test_a_segment_that_is_not_canonical_base64url(
        self, shape: Callable[[str, str, str], str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        header, payload, signature = _hs256({"alg": "HS256", "typ": "JWT"}, _claims()).split(".")
        looked_up: list[object] = []
        real = Hs256Signer.verification_key

        async def spy(signer: Hs256Signer) -> Any:
            looked_up.append(signer)

            return await real(signer)

        monkeypatch.setattr(Hs256Signer, "verification_key", spy)

        await _refused(_hs256_service(), shape(header, payload, signature))
        # Refused by the parse, before any key is looked up: not by the signature check.
        assert looked_up == []

    async def test_non_zero_trailing_bits_in_a_segment(self) -> None:
        # 32 signature bytes leave two bits of the last character unused: setting one spells
        # the same bytes.
        header, payload, signature = _hs256({"alg": "HS256", "typ": "JWT"}, _claims()).split(".")
        alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
        last = alphabet[alphabet.index(signature[-1]) | 0b01]

        await _refused(_hs256_service(), f"{header}.{payload}.{signature[:-1]}{last}")

    @pytest.mark.parametrize(
        "header",
        [
            pytest.param('{"alg":"none","alg":"HS256","typ":"JWT"}', id="repeated-alg"),
            pytest.param('{"alg":"HS256","typ":"JWT","typ":"JWT"}', id="repeated-typ"),
            pytest.param('{"alg":"HS256","kid":"a","kid":"b"}', id="repeated-kid"),
        ],
    )
    async def test_a_repeated_member_in_the_header(self, header: str) -> None:
        await _refused(_hs256_service(), _hs256(header, _claims()))

    async def test_a_repeated_member_in_the_payload(self) -> None:
        claims = _claims()
        body = json.dumps(claims)[:-1] + f', "sub": "{uuid4()}"}}'

        await _refused(_hs256_service(), _hs256({"alg": "HS256", "typ": "JWT"}, body))

    @pytest.mark.parametrize(
        "extra",
        [
            pytest.param({"crit": ["exp"], "exp": 1}, id="crit"),
            pytest.param({"jku": "https://evil.example/jwks"}, id="jku"),
            pytest.param({"jwk": {"kty": "oct", "k": _b64(_SECRET)}}, id="jwk"),
            pytest.param({"x5u": "https://evil.example/cert"}, id="x5u"),
            pytest.param({"x5c": ["MIIB"]}, id="x5c"),
            pytest.param({"b64": True}, id="b64"),
            pytest.param({"cty": "JWT"}, id="cty"),
            pytest.param({"x5t": "abc"}, id="x5t"),
            pytest.param({"foo": "bar"}, id="unknown"),
        ],
    )
    async def test_a_header_member_issue_token_never_writes(self, extra: dict[str, Any]) -> None:
        await _refused(_hs256_service(), _hs256({"alg": "HS256", "typ": "JWT", **extra}, _claims()))

    @pytest.mark.parametrize(
        "header",
        [
            pytest.param({"typ": "JWT"}, id="no-alg"),
            pytest.param({"alg": ["HS256"], "typ": "JWT"}, id="list-alg"),
            pytest.param({"alg": None, "typ": "JWT"}, id="null-alg"),
            pytest.param({"alg": "HS256", "kid": 1}, id="integer-kid"),
            pytest.param({"alg": "HS256", "kid": None}, id="null-kid"),
            pytest.param({"alg": "HS256", "kid": ["k1"]}, id="list-kid"),
            pytest.param({"alg": "HS256", "kid": {"k": 1}}, id="object-kid"),
            pytest.param({"alg": "HS256", "typ": "JOSE"}, id="typ-jose"),
            pytest.param({"alg": "HS256", "typ": "at+jwt"}, id="typ-at-jwt"),
            pytest.param({"alg": "HS256", "typ": 1}, id="integer-typ"),
        ],
    )
    async def test_a_header_member_of_the_wrong_shape(self, header: dict[str, Any]) -> None:
        await _refused(_hs256_service(), _hs256(header, _claims()))

    @pytest.mark.parametrize("typ", ["jwt", "Jwt"])
    async def test_typ_is_compared_without_case(self, typ: str) -> None:
        token = _hs256({"alg": "HS256", "typ": typ}, _claims())

        assert (await _hs256_service().verify_token(token))["iss"] == "it"

    async def test_a_header_without_typ_passes(self) -> None:
        token = _hs256({"alg": "HS256"}, _claims())

        assert (await _hs256_service().verify_token(token))["iss"] == "it"

    @pytest.mark.parametrize(
        ("header", "payload"),
        [
            pytest.param("[]", _claims(), id="header-list"),
            pytest.param('"HS256"', _claims(), id="header-string"),
            pytest.param({"alg": "HS256"}, "[1]", id="payload-list"),
            pytest.param({"alg": "HS256"}, "null", id="payload-null"),
            pytest.param("{\"alg\":\"HS256\"", _claims(), id="header-truncated"),
            pytest.param("﻿{\"alg\":\"HS256\"}", _claims(), id="header-bom"),
        ],
    )
    async def test_a_segment_that_is_not_a_json_object(
        self, header: dict[str, Any] | str, payload: dict[str, Any] | str
    ) -> None:
        await _refused(_hs256_service(), _hs256(header, payload))

    @pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
    async def test_a_number_json_does_not_have(self, constant: str) -> None:
        body = json.dumps(_claims())[:-1] + f', "pep": {constant}}}'

        await _refused(_hs256_service(), _hs256({"alg": "HS256"}, body))

    @pytest.mark.parametrize("number", ["1e999", "-1e999", '{"n": [1e400]}'])
    async def test_a_number_that_overflows_to_infinity(self, number: str) -> None:
        body = json.dumps(_claims())[:-1] + f', "pep": {number}}}'

        await _refused(_hs256_service(), _hs256({"alg": "HS256"}, body))

    async def test_a_finite_fraction_still_passes(self) -> None:
        token = _hs256({"alg": "HS256"}, json.dumps(_claims())[:-1] + ', "pep": 1.5e3}')

        assert (await _hs256_service().verify_token(token))["pep"] == 1500.0

    async def test_a_segment_that_is_not_utf8(self) -> None:
        header = b'{"alg":"HS256","x":"\xff"}'
        signing_input = f"{_b64(header)}.{_b64(_json(_claims()))}"
        signature = hmac.new(_SECRET, signing_input.encode(), hashlib.sha256).digest()

        await _refused(_hs256_service(), f"{signing_input}.{_b64(signature)}")


# ....................... #


def _rsa() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


_CLASSICAL: list[tuple[str, Callable[[], Any]]] = [
    ("RS256", _rsa),
    ("RS384", _rsa),
    ("RS512", _rsa),
    ("ES256", lambda: ec.generate_private_key(ec.SECP256R1())),
    ("ES384", lambda: ec.generate_private_key(ec.SECP384R1())),
    ("ES512", lambda: ec.generate_private_key(ec.SECP521R1())),
    ("EdDSA", ed25519.Ed25519PrivateKey.generate),
]


class TestForzeIssuedTokens:
    async def test_an_hs256_token_passes_unchanged(self) -> None:
        for kid in (None, "h1"):
            service = AccessTokenService(signer=Hs256Signer(secret=_SECRET, kid=kid), config=_CFG)
            token = await service.issue_token(principal_id=uuid4())

            assert (await service.verify_token(token))["iss"] == "it"

    @pytest.mark.parametrize(("algorithm", "key"), _CLASSICAL, ids=[a for a, _ in _CLASSICAL])
    async def test_an_asymmetric_token_passes_unchanged(
        self, algorithm: str, key: Callable[[], Any]
    ) -> None:
        service = AccessTokenService(
            signer=LocalAsymmetricSigner(private_key=key(), algorithm=algorithm, kid="k1"),
            config=_CFG,
        )
        token = await service.issue_token(
            principal_id=uuid4(),
            tenant_id=uuid4(),
            session_id=uuid4(),
            family_id=uuid4(),
            epoch=3,
            context=AuthnContext(amr=frozenset({"pwd", "otp"}), auth_time=utcnow()),
        )

        claims = await service.verify_token(token)

        assert {"tid", "sid", "fam", "pep", "amr", "auth_time"} <= claims.keys()


# ....................... #


@functools.cache
def _issued() -> tuple[AccessTokenService, str]:
    """A service and one token it issued, made once for the property tests."""

    service = AccessTokenService(signer=Hs256Signer(secret=_SECRET, kid="h1"), config=_CFG)

    return service, asyncio.run(service.issue_token(principal_id=uuid4(), session_id=uuid4()))


def _outcome(service: AccessTokenService, token: str) -> str:
    try:
        asyncio.run(service.verify_token(token))

    except CoreException as error:
        return f"{error.kind}:{error.code}:{error.summary}"

    return "passed"


_REFUSED = "authentication:invalid_access_token:Invalid access token"
_ANY_CHAR = st.characters(exclude_categories=()) | st.characters(categories=["Cs"])


def _any_text(max_size: int) -> st.SearchStrategy[str]:
    """Strings of any code points, lone surrogates drawn often: ``st.text`` all but never
    draws one."""

    return st.lists(_ANY_CHAR, max_size=max_size).map("".join)


class TestMutatedTokens:
    @settings(max_examples=400, deadline=None)
    @given(
        segment=st.integers(0, 2),
        at=st.integers(0, 10_000),
        drop=st.integers(0, 4),
        insert=_any_text(6),
    )
    def test_a_mutated_segment_is_refused_and_nothing_else_escapes(
        self, segment: int, at: int, drop: int, insert: str
    ) -> None:
        service, token = _issued()
        parts = token.split(".")
        cut = at % (len(parts[segment]) + 1)
        parts[segment] = parts[segment][:cut] + insert + parts[segment][cut + drop :]
        mutated = ".".join(parts)
        assume(mutated != token)

        assert _outcome(service, mutated) == _REFUSED

    @settings(max_examples=300, deadline=None)
    @given(_any_text(200))
    def test_any_string_is_refused_and_nothing_else_escapes(self, text: str) -> None:
        service, _ = _issued()

        assert _outcome(service, text) == _REFUSED


# ....................... #


@functools.cache
def _ml_dsa_65() -> Any:
    try:
        from cryptography.hazmat.primitives.asymmetric import mldsa

        return mldsa.MLDSA65PrivateKey.generate()

    except (ImportError, UnsupportedAlgorithm):  # an older cryptography, or no ML-DSA backend
        return None


def _ml_dsa_token(**header: Any) -> str:
    """A compact JWS signed with ML-DSA-65 over its exact signing input, with no context."""

    key = _ml_dsa_65()

    if key is None:
        pytest.skip("this cryptography backend has no ML-DSA")

    signing_input = f"{_b64(_json({'alg': 'ML-DSA-65', 'typ': 'JWT', **header}))}.{_b64(_json(_claims()))}"

    return f"{signing_input}.{_b64(key.sign(signing_input.encode()))}"


class _ConfiguredSuite:
    """A verifier configured with *algorithm*, as a signer of a suite PyJWT lacks is."""

    def __init__(self, algorithm: str, kid: str | None = None) -> None:
        self.algorithm = algorithm
        self.kid = kid

    async def sign(self, signing_input: bytes) -> bytes:
        raise NotImplementedError

    async def verification_key(self) -> Any:
        return b"unused"

    async def public_jwk(self) -> dict[str, Any] | None:
        return None


def _es256_signer(kid: str | None = "e1") -> LocalAsymmetricSigner:
    return LocalAsymmetricSigner(
        private_key=ec.generate_private_key(ec.SECP256R1()), algorithm="ES256", kid=kid
    )


class TestDowngrade:
    async def test_an_ml_dsa_token_is_refused_by_a_classical_service(self) -> None:
        for signer in (_es256_signer(kid=None), Hs256Signer(secret=_SECRET)):
            await _refused(AccessTokenService(signer=signer, config=_CFG), _ml_dsa_token())

    async def test_a_classical_token_is_refused_by_an_ml_dsa_service(self) -> None:
        issuer = AccessTokenService(signer=_es256_signer(kid=None), config=_CFG)
        token = await issuer.issue_token(principal_id=uuid4())

        await _refused(
            AccessTokenService(signer=_ConfiguredSuite("ML-DSA-65"), config=_CFG),  # type: ignore[arg-type]
            token,
        )

    @pytest.mark.parametrize("alg", ["ML-DSA-65", "ML-DSA-44", "HS256", "RS256", "EdDSA", "none"])
    async def test_a_header_alg_other_than_the_verifiers_is_refused(self, alg: str) -> None:
        # Signed with the ES256 key's public PEM as an HMAC secret: the classic confusion.
        signer = _es256_signer()
        service = AccessTokenService(signer=signer, config=_CFG)
        pem = signer.private_key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
        signing_input = f"{_b64(_json({'alg': alg, 'kid': 'e1'}))}.{_b64(_json(_claims()))}"
        signature = hmac.new(pem, signing_input.encode(), hashlib.sha256).digest()

        await _refused(service, f"{signing_input}.{_b64(signature)}")

    async def test_an_ml_dsa_header_is_refused_under_an_ml_dsa_kid_the_service_lacks(self) -> None:
        service = AccessTokenService(signer=_es256_signer(), config=_CFG)

        await _refused(service, _ml_dsa_token(kid="m1"))

    async def test_a_signature_of_the_wrong_length_for_its_suite_is_refused(self) -> None:
        service = AccessTokenService(signer=_es256_signer(), config=_CFG)
        token = await service.issue_token(principal_id=uuid4())
        header, payload, signature = token.split(".")
        raw = base64.urlsafe_b64decode(signature + "==")

        for wrong in (raw + b"\x00", raw[:-1], raw * 2):
            await _refused(service, f"{header}.{payload}.{_b64(wrong)}")

    async def test_a_stripped_signature_is_refused(self) -> None:
        service = AccessTokenService(signer=_es256_signer(), config=_CFG)
        header, payload, _ = (await service.issue_token(principal_id=uuid4())).split(".")

        await _refused(service, f"{header}.{payload}.")
        await _refused(service, f"{header}.{payload}")

    async def test_alg_none_is_refused(self) -> None:
        service = AccessTokenService(signer=Hs256Signer(secret=_SECRET), config=_CFG)
        header = _b64(_json({"alg": "none", "typ": "JWT"}))
        payload = _b64(_json(_claims()))

        await _refused(service, f"{header}.{payload}.")
        await _refused(service, f"{header}.{payload}.{_b64(b'x' * 32)}")

    async def test_a_token_of_a_retired_key_is_refused_once_its_verifier_is_dropped(
        self,
    ) -> None:
        old, new = _es256_signer(kid="k1"), _es256_signer(kid="k2")
        overlap = AccessTokenService(signer=new, additional_verifiers=(old,), config=_CFG)
        token = await AccessTokenService(signer=old, config=_CFG).issue_token(principal_id=uuid4())

        assert (await overlap.verify_token(token))["iss"] == "it"
        await _refused(AccessTokenService(signer=new, config=_CFG), token)

    async def test_an_rsa_pss_signature_under_rs256_is_refused(self) -> None:
        key = _rsa()
        service = AccessTokenService(
            signer=LocalAsymmetricSigner(private_key=key, algorithm="RS256", kid="r1"),
            config=_CFG,
        )
        signing_input = f"{_b64(_json({'alg': 'RS256', 'kid': 'r1'}))}.{_b64(_json(_claims()))}"
        signature = key.sign(
            signing_input.encode(),
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32),
            hashes.SHA256(),
        )

        await _refused(service, f"{signing_input}.{_b64(signature)}")


# ....................... #


class TestMaxTokenBytes:
    @pytest.mark.parametrize("value", [0, -1, True, 1.5, "8192", None])
    def test_a_cap_that_is_not_a_positive_integer_is_refused(self, value: object) -> None:
        with pytest.raises(CoreException) as caught:
            AccessTokenConfig(max_token_bytes=value)  # type: ignore[arg-type]

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    def test_a_lower_cap_builds(self) -> None:
        assert AccessTokenConfig(max_token_bytes=2048).max_token_bytes == 2048
