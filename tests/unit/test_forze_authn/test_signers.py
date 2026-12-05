"""Tests for pluggable JWT signers (HS256 / asymmetric) and JWKS production."""

from __future__ import annotations

import secrets
from uuid import uuid4

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa
from jwt import PyJWK

from forze.base.exceptions import CoreException, ExceptionKind
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    LocalAsymmetricSigner,
    jwks_document,
)

# ----------------------- #

_CFG = AccessTokenConfig(issuer="it", audience="api")


def _svc(signer) -> AccessTokenService:  # type: ignore[no-untyped-def]
    return AccessTokenService(signer=signer, config=_CFG)


# ----------------------- #


async def test_hs256_round_trip() -> None:
    svc = _svc(Hs256Signer(secret=secrets.token_bytes(32)))
    pid = uuid4()

    claims = await svc.verify_token(await svc.issue_token(principal_id=pid))

    assert claims["sub"] == str(pid)


@pytest.mark.parametrize(
    ("signer_factory", "alg"),
    [
        (lambda: rsa.generate_private_key(public_exponent=65537, key_size=2048), "RS256"),
        (lambda: ec.generate_private_key(ec.SECP256R1()), "ES256"),
        (ed25519.Ed25519PrivateKey.generate, "EdDSA"),
    ],
)
async def test_asymmetric_round_trip(signer_factory, alg) -> None:  # type: ignore[no-untyped-def]
    svc = _svc(LocalAsymmetricSigner(private_key=signer_factory(), algorithm=alg, kid="k1"))
    pid = uuid4()

    token = await svc.issue_token(principal_id=pid, tenant_id=uuid4())
    claims = await svc.verify_token(token)

    assert claims["sub"] == str(pid)
    assert "tid" in claims


async def test_asymmetric_token_verifiable_via_jwks() -> None:
    """An external verifier validates our RS256 token using only the JWKS."""

    signer = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
        kid="key-1",
    )
    svc = _svc(signer)
    pid = uuid4()
    token = await svc.issue_token(principal_id=pid)

    doc = await jwks_document(signer)
    assert len(doc["keys"]) == 1
    assert doc["keys"][0]["kid"] == "key-1"
    assert doc["keys"][0]["use"] == "sig"

    public_key = PyJWK(doc["keys"][0]).key
    claims = jwt.decode(token, key=public_key, algorithms=["RS256"], issuer="it", audience="api")
    assert claims["sub"] == str(pid)


async def test_eddsa_token_verifiable_via_an_okp_jwk() -> None:
    """An external verifier validates our EdDSA token using only its published OKP key."""

    signer = LocalAsymmetricSigner(
        private_key=ed25519.Ed25519PrivateKey.generate(), algorithm="EdDSA", kid="ed-1"
    )
    pid = uuid4()
    token = await _svc(signer).issue_token(principal_id=pid)

    (jwk,) = (await jwks_document(signer))["keys"]
    assert (jwk["kty"], jwk["crv"], jwk["alg"], jwk["kid"]) == ("OKP", "Ed25519", "EdDSA", "ed-1")
    assert jwt.get_unverified_header(token)["alg"] == "EdDSA"

    public_key = PyJWK(jwk).key
    claims = jwt.decode(token, key=public_key, algorithms=["EdDSA"], issuer="it", audience="api")
    assert claims["sub"] == str(pid)


async def test_asymmetric_rejects_token_from_a_different_key() -> None:
    signer_a = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
    )
    signer_b = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
    )
    token = await _svc(signer_a).issue_token(principal_id=uuid4())

    with pytest.raises(CoreException) as excinfo:
        await _svc(signer_b).verify_token(token)

    assert excinfo.value.code == "invalid_access_token"


async def test_kid_rotation_overlap() -> None:
    """During rotation, the new signer issues; both old and new tokens verify."""

    old = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
        kid="k1",
    )
    new = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
        kid="k2",
    )
    pid = uuid4()
    old_token = await _svc(old).issue_token(principal_id=pid)

    rotated = AccessTokenService(
        signer=new, config=_CFG, additional_verifiers=(old,)
    )
    new_token = await rotated.issue_token(principal_id=pid)

    assert jwt.get_unverified_header(new_token)["kid"] == "k2"
    assert (await rotated.verify_token(old_token))["sub"] == str(pid)  # overlap
    assert (await rotated.verify_token(new_token))["sub"] == str(pid)


async def test_unknown_kid_is_rejected() -> None:
    a = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
        kid="k1",
    )
    b = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
        kid="k2",
    )
    token = await _svc(a).issue_token(principal_id=uuid4())  # carries kid k1

    with pytest.raises(CoreException) as excinfo:
        await _svc(b).verify_token(token)  # only knows k2

    assert excinfo.value.code == "invalid_access_token"


async def test_jwks_document_excludes_symmetric_signers() -> None:
    hs = Hs256Signer(secret=secrets.token_bytes(32))
    rs = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
    )

    doc = await jwks_document(hs, rs)

    # Only the asymmetric signer contributes — the HMAC secret must stay private.
    assert len(doc["keys"]) == 1


@pytest.mark.parametrize("alg", ["ES999", "RS1", "RSA256", "PS256", "HS256", "", "eddsa"])
def test_local_asymmetric_signer_refuses_an_unsupported_algorithm(alg: str) -> None:
    with pytest.raises(CoreException) as excinfo:
        LocalAsymmetricSigner(private_key=ec.generate_private_key(ec.SECP256R1()), algorithm=alg)

    assert excinfo.value.kind is ExceptionKind.CONFIGURATION


_RSA = rsa.generate_private_key(public_exponent=65537, key_size=2048)
_EC = ec.generate_private_key(ec.SECP256R1())
_EC384 = ec.generate_private_key(ec.SECP384R1())
_EC521 = ec.generate_private_key(ec.SECP521R1())
_ED = ed25519.Ed25519PrivateKey.generate()


@pytest.mark.parametrize(
    ("key", "alg"),
    [
        *((_RSA, alg) for alg in ("RS256", "RS384", "RS512")),
        (_EC, "ES256"),
        (_EC384, "ES384"),
        (_EC521, "ES512"),
        (_ED, "EdDSA"),
    ],
)
def test_local_asymmetric_signer_accepts_each_supported_algorithm(key: object, alg: str) -> None:
    assert LocalAsymmetricSigner(private_key=key, algorithm=alg).algorithm == alg


@pytest.mark.parametrize(
    ("key", "alg"),
    [
        (_EC, "RS256"),
        (_RSA, "ES256"),
        (_EC, "EdDSA"),
        (b"not-a-key", "RS256"),
        (_EC, "ES384"),
        (_EC, "ES512"),
        (_EC384, "ES256"),
    ],
    ids=[
        "ec-as-rs256",
        "rsa-as-es256",
        "ec-as-eddsa",
        "bytes-as-rs256",
        "p256-as-es384",
        "p256-as-es512",
        "p384-as-es256",
    ],
)
def test_local_asymmetric_signer_refuses_a_key_that_does_not_sign_with_its_algorithm(
    key: object, alg: str
) -> None:
    with pytest.raises(CoreException) as excinfo:
        LocalAsymmetricSigner(private_key=key, algorithm=alg)

    assert excinfo.value.kind is ExceptionKind.CONFIGURATION
