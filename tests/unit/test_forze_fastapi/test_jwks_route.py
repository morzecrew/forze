"""Tests for the JWKS route."""

from __future__ import annotations

import secrets
from uuid import uuid4

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jwt")

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from forze.base.crypto.mldsa import MlDsaSigningKey
from forze_fastapi.routes import attach_jwks_route
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    LocalAsymmetricSigner,
    MlDsaSigner,
    jwks_document,
)

# ----------------------- #


def _client(*signers) -> TestClient:  # type: ignore[no-untyped-def]
    router = APIRouter()
    attach_jwks_route(router, lambda: jwks_document(*signers))
    app = FastAPI()
    app.include_router(router)
    return TestClient(app)


def test_jwks_route_publishes_asymmetric_keys_only() -> None:
    rs = LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
        kid="key-1",
    )
    hs = Hs256Signer(secret=secrets.token_bytes(32))

    resp = _client(rs, hs).get("/.well-known/jwks.json")

    assert resp.status_code == 200
    body = resp.json()
    assert len(body["keys"]) == 1  # the HMAC secret is never published
    assert body["keys"][0]["kid"] == "key-1"
    assert body["keys"][0]["alg"] == "RS256"
    assert "max-age" in resp.headers["cache-control"]


def test_jwks_route_empty_for_symmetric_only() -> None:
    resp = _client(Hs256Signer(secret=secrets.token_bytes(32))).get(
        "/.well-known/jwks.json"
    )

    assert resp.status_code == 200
    assert resp.json() == {"keys": []}


# ....................... #


def _rs256() -> LocalAsymmetricSigner:
    return LocalAsymmetricSigner(
        private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        algorithm="RS256",
        kid="r1",
    )


_ML_DSA = MlDsaSigner(signing_key=MlDsaSigningKey.from_seed("ml-dsa-65", bytes(32)), kid="m1")


def test_the_document_carries_an_akp_key_beside_rsa() -> None:
    keys = _client(_rs256(), _ML_DSA).get("/.well-known/jwks.json").json()["keys"]

    assert [(key["kty"], key["kid"], key["alg"]) for key in keys] == [
        ("RSA", "r1", "RS256"),
        ("AKP", "m1", "ML-DSA-65"),
    ]
    assert set(keys[1]) == {"kty", "alg", "pub", "use", "kid"}


async def test_pyjwt_loads_the_mixed_set_and_verifies_a_classical_token() -> None:
    rs = _rs256()
    service = AccessTokenService(signer=rs, config=AccessTokenConfig(issuer="it", audience="api"))
    token = await service.issue_token(principal_id=uuid4())
    document = _client(rs, _ML_DSA).get("/.well-known/jwks.json").json()

    key_set = jwt.PyJWKSet.from_dict(document)  # the AKP key is skipped, not refused

    assert [key.key_id for key in key_set.keys] == ["r1"]
    claims = jwt.decode(token, key=key_set["r1"], algorithms=["RS256"], audience="api", issuer="it")
    assert claims["iss"] == "it"


def test_a_document_of_akp_keys_alone_does_not_load_in_pyjwt() -> None:
    # Why the document keeps a classical key through the overlap: PyJWT refuses the whole set.
    document = _client(_ML_DSA).get("/.well-known/jwks.json").json()

    with pytest.raises(jwt.PyJWKSetError):
        jwt.PyJWKSet.from_dict(document)
