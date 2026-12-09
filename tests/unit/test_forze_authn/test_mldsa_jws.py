"""ML-DSA access tokens: the RFC 9964 compact JWS ``MlDsaSigner`` issues and its verify path.

The signer signs the exact signing input with the empty context and publishes an ``AKP`` JWK.
The verifier the token's ``kid`` selects fixes the suite, so a header can neither choose ML-DSA
nor leave it; the signature is checked before the payload is read, and the claims are checked
as ``jwt.decode`` checks a classical token's. The last class walks the migration from a
classical issuer: a token issued before the switch verifies through the overlap and is refused
once its verifier is dropped. The second implementation is in ``test_mldsa_jws_interop.py``.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric import ec, mldsa

from forze.application.contracts.authn import AuthnContext
from forze.base.crypto import selftest
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import FrozenTimeSource, bind_time_source, utcnow
from forze_identity.authn import AuthnKernelConfig, build_authn_shared_services
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    LocalAsymmetricSigner,
    MlDsaSigner,
    SignerPort,
    jwks_document,
)
from forze_identity.authn.services import access_token as access_token_module

pytestmark = pytest.mark.unit

# ----------------------- #

_SEED = bytes(range(32))
_SECRET = b"s" * 32
_CFG = AccessTokenConfig(issuer="it", audience="api")
_PARAMETER_SETS = pytest.mark.parametrize("parameter_set", ["ml-dsa-44", "ml-dsa-65", "ml-dsa-87"])
_SIGNATURE_BYTES = {"ml-dsa-44": 2420, "ml-dsa-65": 3309, "ml-dsa-87": 4627}


def _signer(
    parameter_set: Any = "ml-dsa-65", *, kid: str = "m1", seed: bytes = _SEED
) -> MlDsaSigner:
    return MlDsaSigner(signing_key=MlDsaSigningKey.from_seed(parameter_set, seed), kid=kid)


def _service(signer: SignerPort, *verifiers: SignerPort, **config: Any) -> AccessTokenService:
    return AccessTokenService(
        signer=signer,
        additional_verifiers=verifiers,
        config=AccessTokenConfig(issuer="it", audience="api", **config),
    )


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _unb64(segment: str) -> bytes:
    return base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4))


def _claims(**changes: Any) -> dict[str, Any]:
    """The claims ``issue_token`` writes; a change to ``...`` removes that claim."""

    now = int(utcnow().timestamp())
    claims = {"iss": "it", "aud": "api", "sub": str(uuid4()), "iat": now, "exp": now + 600}
    claims.update(changes)

    return {name: value for name, value in claims.items() if value is not ...}


def _signing_input(header: dict[str, Any], claims: dict[str, Any]) -> bytes:
    return f"{_b64(json.dumps(header).encode())}.{_b64(json.dumps(claims).encode())}".encode()


async def _ml_dsa_token(
    claims: dict[str, Any],
    *,
    signer: MlDsaSigner | None = None,
    context: bytes = b"",
    **header: Any,
) -> str:
    """A compact JWS over these claims, signed by *signer*'s key under *context*; *header*
    overrides the members ``issue_token`` writes, and ``...`` removes one."""

    signer = signer or _signer()
    members = {"alg": signer.algorithm, "typ": "JWT", "kid": signer.kid, **header}
    signing_input = _signing_input({k: v for k, v in members.items() if v is not ...}, claims)
    signature = signer.signing_key.sign(signing_input, context=context)

    return f"{signing_input.decode()}.{_b64(signature)}"


def _hs256_token(claims: dict[str, Any]) -> str:
    signing_input = _signing_input({"alg": "HS256", "typ": "JWT"}, claims)

    return f"{signing_input.decode()}.{_b64(hmac.new(_SECRET, signing_input, hashlib.sha256).digest())}"


async def _verdict(service: AccessTokenService, token: str) -> str:
    """``ok``, or the code the token is refused with."""

    try:
        await service.verify_token(token)

    except CoreException as error:
        assert error.kind is ExceptionKind.AUTHENTICATION
        assert error.code is not None
        return error.code

    return "ok"


async def _refused(service: AccessTokenService, token: str) -> None:
    with pytest.raises(CoreException) as caught:
        await service.verify_token(token)

    assert caught.value.code == "invalid_access_token"
    assert caught.value.summary == "Invalid access token"


def _es256(kid: str | None = "e1") -> LocalAsymmetricSigner:
    return LocalAsymmetricSigner(
        private_key=ec.generate_private_key(ec.SECP256R1()), algorithm="ES256", kid=kid
    )


# ....................... #


class TestTheSigner:
    @_PARAMETER_SETS
    async def test_a_token_carries_the_parameter_set_and_round_trips(
        self, parameter_set: str
    ) -> None:
        signer = _signer(parameter_set)
        service = _service(signer)
        context = AuthnContext(amr=frozenset({"pwd"}), auth_time=utcnow())
        principal = uuid4()

        token = await service.issue_token(
            principal_id=principal,
            tenant_id=uuid4(),
            session_id=uuid4(),
            family_id=uuid4(),
            epoch=7,
            context=context,
        )
        header, _, signature = token.split(".")

        assert signer.algorithm == parameter_set.upper()
        assert json.loads(_unb64(header)) == {
            "alg": parameter_set.upper(),
            "typ": "JWT",
            "kid": "m1",
        }
        assert len(_unb64(signature)) == _SIGNATURE_BYTES[parameter_set]
        assert len(token) <= AccessTokenConfig().max_token_bytes
        claims = await service.verify_token(token)
        assert (claims["sub"], claims["pep"], claims["amr"]) == (str(principal), 7, ["pwd"])

    async def test_the_signature_is_over_the_signing_input_with_the_empty_context(self) -> None:
        signer = _signer()
        token = await _service(signer).issue_token(principal_id=uuid4())
        signing_input, _, signature = token.rpartition(".")
        key = await signer.verification_key()

        key.verify(_unb64(signature), signing_input.encode())

        with pytest.raises(InvalidSignature):
            key.verify(_unb64(signature), signing_input.encode(), b"forze")

    async def test_the_jwk_is_akp_with_the_raw_public_key_and_no_private_part(self) -> None:
        signer = _signer("ml-dsa-87", kid="m87")
        raw = signer.signing_key.verifying_key().public_bytes()

        assert await signer.public_jwk() == {
            "kty": "AKP",
            "alg": "ML-DSA-87",
            "pub": _b64(raw),
            "use": "sig",
            "kid": "m87",
        }

    async def test_the_verification_key_is_a_pyca_key_that_compares_by_value(self) -> None:
        key = await _signer().verification_key()

        assert isinstance(key, mldsa.MLDSA65PublicKey)
        assert key == await _signer().verification_key()
        assert key != await _signer(seed=bytes(32)).verification_key()
        assert isinstance(key, access_token_module._IMMUTABLE_KEY)  # pyright: ignore[reportPrivateUsage]

    @pytest.mark.parametrize("kid", ["", None, 1])
    def test_a_blank_or_missing_kid_is_refused(self, kid: Any) -> None:
        with pytest.raises(CoreException) as caught:
            MlDsaSigner(signing_key=MlDsaSigningKey.from_seed("ml-dsa-65", _SEED), kid=kid)

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    @pytest.mark.parametrize(
        "key",
        [
            mldsa.MLDSA65PrivateKey.from_seed_bytes(_SEED),
            MlDsaSigningKey.from_seed("ml-dsa-65", _SEED).verifying_key(),
            _SEED,
            None,
        ],
        ids=["pyca-key", "verifying-key", "seed", "none"],
    )
    def test_anything_but_a_typed_signing_key_is_refused(self, key: Any) -> None:
        with pytest.raises(CoreException) as caught:
            MlDsaSigner(signing_key=key, kid="m1")

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    def test_the_key_never_shows(self) -> None:
        assert repr(_signer()) == "MlDsaSigner(kid='m1')"

    async def test_a_token_over_the_size_cap_is_refused_when_issued(self) -> None:
        # Verify would refuse it on every request; issuing says so at the first login instead.
        service = _service(_signer("ml-dsa-44"), max_token_bytes=2048)

        with pytest.raises(CoreException, match="longer than max_token_bytes") as caught:
            await service.issue_token(principal_id=uuid4())

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    def test_a_backend_without_ml_dsa_builds_no_key_to_sign_with(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        report = selftest.native_self_test()
        unsupported = selftest.NativeSelfTest(
            cryptography_version=report.cryptography_version,
            openssl_version=report.openssl_version,
            results={**report.results, "ml-dsa-65": "unsupported"},
        )
        monkeypatch.setattr(selftest, "native_self_test", lambda: unsupported)

        with pytest.raises(CoreException) as caught:
            MlDsaSigningKey.from_seed("ml-dsa-65", _SEED)

        assert caught.value.code == "core.crypto.native_unsupported"


# ....................... #


class TestTheVerifyPath:
    async def test_a_signature_made_with_a_context_is_refused(self) -> None:
        signer = _signer()

        await _refused(_service(signer), await _ml_dsa_token(_claims(), context=b"forze"))
        assert (await _service(signer).verify_token(await _ml_dsa_token(_claims())))["iss"] == "it"

    async def test_a_signature_of_the_wrong_length_is_refused(self) -> None:
        signer = _signer()
        service = _service(signer)
        signing_input, _, signature = (await service.issue_token(principal_id=uuid4())).rpartition(
            "."
        )
        raw = _unb64(signature)
        other = _unb64(
            (await _service(_signer("ml-dsa-44")).issue_token(principal_id=uuid4())).rpartition(
                "."
            )[2]
        )

        for wrong in (raw + b"\x00", raw[:-1], raw[:2420], other):
            await _refused(service, f"{signing_input}.{_b64(wrong)}")

    async def test_a_stripped_or_altered_signature_is_refused(self) -> None:
        service = _service(_signer())
        signing_input, _, signature = (await service.issue_token(principal_id=uuid4())).rpartition(
            "."
        )
        raw = bytearray(_unb64(signature))
        raw[100] ^= 1

        await _refused(service, f"{signing_input}.")
        await _refused(service, signing_input)
        await _refused(service, f"{signing_input}.{_b64(bytes(raw))}")

    @pytest.mark.parametrize("alg", ["ML-DSA-44", "ML-DSA-87", "ES256", "HS256", "EdDSA", "none"])
    async def test_a_header_alg_other_than_the_verifiers_is_refused(self, alg: str) -> None:
        # Signed by the verifier's own key: only the header lies.
        await _refused(_service(_signer()), await _ml_dsa_token(_claims(), alg=alg))

    async def test_an_ml_dsa_token_is_refused_by_a_classical_service_and_the_reverse(self) -> None:
        ml_dsa = await _ml_dsa_token(_claims())
        kidless = await _ml_dsa_token(_claims(), kid=...)
        es256 = _es256(kid=None)
        # Without a kid, the token selects the issuing signer, whose suite is not the token's.
        classical = await _service(es256).issue_token(principal_id=uuid4())

        for service in (_service(es256), _service(Hs256Signer(secret=_SECRET))):
            await _refused(service, ml_dsa)
            await _refused(service, kidless)

        await _refused(_service(_signer()), classical)

    async def test_a_verifier_holding_a_key_of_another_parameter_set_refuses(self) -> None:
        class _Mismatched:
            algorithm = "ML-DSA-65"
            kid = "m1"

            async def sign(self, signing_input: bytes) -> bytes:
                return await _signer().sign(signing_input)

            async def verification_key(self) -> Any:
                return await _signer("ml-dsa-44").verification_key()

            async def public_jwk(self) -> dict[str, Any] | None:
                return None

        service = _service(_Mismatched())

        await _refused(service, await service.issue_token(principal_id=uuid4()))

    async def test_the_payload_is_read_only_once_the_signature_holds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        reads: list[bytes] = []
        real = access_token_module._json_object  # pyright: ignore[reportPrivateUsage]

        def counting(raw: bytes) -> dict[str, Any]:
            reads.append(raw)
            return real(raw)

        monkeypatch.setattr(access_token_module, "_json_object", counting)
        good = await _ml_dsa_token(_claims())
        forged = await _ml_dsa_token(_claims(), signer=_signer(seed=bytes(32)))
        service = _service(_signer())

        await _refused(service, forged)
        assert len(reads) == 1, "the header alone was read"

        await service.verify_token(good)
        assert len(reads) == 3, "the header, then the payload after the signature"

    @pytest.mark.parametrize(
        "changes",
        [
            {},
            *({claim: ...} for claim in ("exp", "iat", "sub", "iss", "aud")),
            *({claim: None} for claim in ("exp", "iat", "sub", "iss", "aud")),
            {"iss": "other"},
            {"iss": 1},
            {"iss": ["it"]},
            {"aud": "other"},
            {"aud": ["api", "other"]},
            {"aud": ["other"]},
            {"aud": []},
            {"aud": ""},
            {"aud": ["api", 1]},
            {"aud": 1},
            {"aud": {"api": 1}},
            {"sub": 1},
            {"sub": ["x"]},
            {"sub": ""},
            {"jti": "j-1"},
            {"jti": 1},
            {"jti": None},
            {"nbf": 0},
            {"nbf": 10**10},
            {"exp": 1},
            {"iat": 10**10},
            {"iat": "soon"},
            {"tid": "t", "extra": {"nested": [1, 2]}},
        ],
    )
    async def test_the_claims_are_judged_as_jwt_decode_judges_them(
        self, changes: dict[str, Any]
    ) -> None:
        claims = _claims(**changes)
        ml_dsa = await _verdict(_service(_signer()), await _ml_dsa_token(claims))
        classical = await _verdict(_service(Hs256Signer(secret=_SECRET)), _hs256_token(claims))

        assert ml_dsa == classical

    @pytest.mark.parametrize("aud", ["", []], ids=["empty-string", "empty-list"])
    async def test_an_empty_aud_is_judged_absent_even_under_an_empty_configured_one(
        self, aud: Any
    ) -> None:
        config = AccessTokenConfig(issuer="it", audience="")
        claims = _claims(aud=aud)
        ml_dsa = AccessTokenService(signer=_signer(), config=config)
        classical = AccessTokenService(signer=Hs256Signer(secret=_SECRET), config=config)

        assert await _verdict(ml_dsa, await _ml_dsa_token(claims)) == await _verdict(
            classical, _hs256_token(claims)
        )


# ....................... #


_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class TestTheMigration:
    """The four steps of moving a classical issuer to ML-DSA, through the kernel config."""

    @pytest.mark.parametrize(
        "old",
        [Hs256Signer(secret=_SECRET), _es256()],
        ids=["hs256-without-kid", "es256-with-kid"],
    )
    async def test_a_token_issued_before_the_switch_verifies_until_its_verifier_is_dropped(
        self, old: SignerPort
    ) -> None:
        new = _signer()

        def service(signer: SignerPort, *verifiers: SignerPort) -> AccessTokenService:
            built = build_authn_shared_services(
                AuthnKernelConfig(access_token_signer=signer, access_token_verifiers=verifiers)
            ).access_svc
            assert built is not None
            return built

        with bind_time_source(FrozenTimeSource(_T0)):
            before = await service(old).issue_token(principal_id=uuid4())

            # 1. Publish the new key beside the old one; the old signer still issues.
            published = service(old, new)
            assert (await published.verify_token(before))["sub"]
            kinds = [key["kty"] for key in (await jwks_document(old, new))["keys"]]
            assert kinds == (["AKP"] if isinstance(old, Hs256Signer) else ["EC", "AKP"])

            # 3. Issue with ML-DSA; the old signer verifies what it issued.
            overlap = service(new, old)
            after = await overlap.issue_token(principal_id=uuid4())
            assert json.loads(_unb64(after.split(".")[0]))["alg"] == "ML-DSA-65"
            assert (await overlap.verify_token(before))["sub"]
            assert (await overlap.verify_token(after))["sub"]

            # 4. Retire the old verifier: its tokens are refused, the new ones are not.
            retired = service(new)
            await _refused(retired, before)
            assert (await retired.verify_token(after))["sub"]

        # Kept through the overlap, the old token still ends at its own expiry and leeway.
        expired = _T0 + AccessTokenConfig().expires_in + timedelta(seconds=10)

        with bind_time_source(FrozenTimeSource(expired)):
            assert await _verdict(service(new, old), before) == "access_token_expired"
