"""Unit tests for the Vault Transit JWT signer (real RSA key, mocked Vault transport)."""

import base64
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("jwt")

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, padding, rsa
from jwt.utils import der_to_raw_signature

from forze.base.exceptions import CoreException
from forze_identity.authn.services import AccessTokenService, jwks_document
from forze_vault import VaultTransitSigner
from forze_vault.kernel.client import VaultClientPort

# ----------------------- #


def _tamper_signature(token: str) -> str:
    """The token with one signature *byte* flipped.

    Rewriting base64url characters is not enough: the last character of an unpadded
    signature carries spare bits that decode to nothing, so a fixed substitution
    sometimes leaves the signature bytes intact and the assertion passes vacuously
    against a token that was never tampered with.
    """

    head, payload, sig = token.split(".")
    raw = base64.urlsafe_b64decode(sig + "=" * (-len(sig) % 4))
    flipped = base64.urlsafe_b64encode(bytes([raw[0] ^ 0xFF]) + raw[1:]).rstrip(b"=")

    return f"{head}.{payload}.{flipped.decode('ascii')}"


# ....................... #


def _pem(public_key: object) -> str:
    return (
        public_key.public_bytes(  # type: ignore[attr-defined]
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        ).decode("ascii")
    )


def _signer_with_real_key(kid: str | None = "v1") -> tuple[VaultTransitSigner, MagicMock]:
    """A VaultTransitSigner whose mocked client signs with a real in-test RSA key."""

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    async def _sign(_name: str, data: bytes, **_kw: object) -> bytes:
        return private_key.sign(data, padding.PKCS1v15(), hashes.SHA256())

    client = MagicMock(spec=VaultClientPort)
    client.transit_sign = AsyncMock(side_effect=_sign)
    client.transit_public_key = AsyncMock(return_value=_pem(private_key.public_key()))

    return VaultTransitSigner(client=client, key_name="jwt", kid=kid), client


def _es256_signer_with_real_key(
    kid: str | None = "v1",
) -> tuple[VaultTransitSigner, MagicMock]:
    """A VaultTransitSigner whose mocked client signs with a real in-test P-256 key.

    The mock returns the raw ``r||s`` signature — exactly what the real client yields
    after base64url-decoding Vault's ``marshaling_algorithm="jws"`` output.
    """

    private_key = ec.generate_private_key(ec.SECP256R1())

    async def _sign(_name: str, data: bytes, **_kw: object) -> bytes:
        der = private_key.sign(data, ec.ECDSA(hashes.SHA256()))
        return der_to_raw_signature(der, ec.SECP256R1())

    client = MagicMock(spec=VaultClientPort)
    client.transit_sign = AsyncMock(side_effect=_sign)
    client.transit_public_key = AsyncMock(return_value=_pem(private_key.public_key()))

    signer = VaultTransitSigner(
        client=client, key_name="jwt-ec", kid=kid, algorithm="ES256"
    )
    return signer, client


# ....................... #


async def test_issue_and_verify_round_trip() -> None:
    signer, _client = _signer_with_real_key()
    svc = AccessTokenService(signer=signer)
    pid = uuid4()

    claims = await svc.verify_token(await svc.issue_token(principal_id=pid))

    assert claims["sub"] == str(pid)


async def test_public_key_is_fetched_once_and_cached() -> None:
    signer, client = _signer_with_real_key()
    svc = AccessTokenService(signer=signer)

    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)
    await signer.public_jwk()

    assert client.transit_public_key.await_count == 1


async def test_public_jwk_shape() -> None:
    signer, _client = _signer_with_real_key(kid="key-9")

    doc = await jwks_document(signer)

    assert doc["keys"][0]["kty"] == "RSA"
    assert doc["keys"][0]["kid"] == "key-9"
    assert doc["keys"][0]["use"] == "sig"
    assert doc["keys"][0]["alg"] == "RS256"


async def test_tampered_token_rejected() -> None:
    signer, _client = _signer_with_real_key()
    svc = AccessTokenService(signer=signer)
    token = await svc.issue_token(principal_id=uuid4())

    with pytest.raises(CoreException):
        await svc.verify_token(_tamper_signature(token))


# ....................... #
# ES256 (ECDSA P-256)


async def test_es256_issue_and_verify_round_trip() -> None:
    signer, client = _es256_signer_with_real_key()
    svc = AccessTokenService(signer=signer)
    pid = uuid4()

    claims = await svc.verify_token(await svc.issue_token(principal_id=pid))

    assert claims["sub"] == str(pid)
    # The signer must request JWS marshaling so Vault returns raw r||s, not DER.
    assert client.transit_sign.await_args.kwargs == {
        "signature_algorithm": None,
        "marshaling_algorithm": "jws",
    }


async def test_es256_token_header_carries_es256_and_kid() -> None:
    import jwt

    signer, _client = _es256_signer_with_real_key(kid="ec-1")
    svc = AccessTokenService(signer=signer)

    token = await svc.issue_token(principal_id=uuid4())
    header = jwt.get_unverified_header(token)

    assert header["alg"] == "ES256"
    assert header["kid"] == "ec-1"


async def test_es256_public_jwk_shape() -> None:
    signer, _client = _es256_signer_with_real_key(kid="ec-9")

    doc = await jwks_document(signer)

    assert doc["keys"][0]["kty"] == "EC"
    assert doc["keys"][0]["crv"] == "P-256"
    assert doc["keys"][0]["alg"] == "ES256"
    assert doc["keys"][0]["kid"] == "ec-9"
    assert doc["keys"][0]["use"] == "sig"


async def test_es256_tampered_token_rejected() -> None:
    signer, _client = _es256_signer_with_real_key()
    svc = AccessTokenService(signer=signer)
    token = await svc.issue_token(principal_id=uuid4())

    with pytest.raises(CoreException):
        await svc.verify_token(_tamper_signature(token))


# ....................... #
# EdDSA (Ed25519)


def _eddsa_signer_with_real_key(kid: str | None = "v1") -> tuple[VaultTransitSigner, MagicMock]:
    """A VaultTransitSigner whose mocked client signs with a real in-test Ed25519 key.

    The mock serves the public key as Vault does for an ``ed25519`` key: its base64 raw
    32 bytes, not PEM.
    """

    private_key = ed25519.Ed25519PrivateKey.generate()
    raw = private_key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )

    async def _sign(_name: str, data: bytes, **_kw: object) -> bytes:
        return private_key.sign(data)

    client = MagicMock(spec=VaultClientPort)
    client.transit_sign = AsyncMock(side_effect=_sign)
    client.transit_public_key = AsyncMock(return_value=base64.b64encode(raw).decode("ascii"))

    signer = VaultTransitSigner(client=client, key_name="jwt-ed", kid=kid, algorithm="EdDSA")
    return signer, client


async def test_eddsa_issue_and_verify_round_trip() -> None:
    signer, client = _eddsa_signer_with_real_key()
    svc = AccessTokenService(signer=signer)
    pid = uuid4()

    claims = await svc.verify_token(await svc.issue_token(principal_id=pid))

    assert claims["sub"] == str(pid)
    # Vault signs the ed25519 input itself: no RSA padding and no prehash requested.
    assert client.transit_sign.await_args.kwargs == {
        "signature_algorithm": None,
        "hash_algorithm": None,
    }


async def test_eddsa_public_jwk_is_an_okp_key() -> None:
    signer, _client = _eddsa_signer_with_real_key(kid="ed-9")

    (jwk,) = (await jwks_document(signer))["keys"]

    assert (jwk["kty"], jwk["crv"], jwk["alg"], jwk["kid"], jwk["use"]) == (
        "OKP",
        "Ed25519",
        "EdDSA",
        "ed-9",
        "sig",
    )


async def test_eddsa_tampered_token_rejected() -> None:
    signer, _client = _eddsa_signer_with_real_key()
    svc = AccessTokenService(signer=signer)
    token = await svc.issue_token(principal_id=uuid4())

    with pytest.raises(CoreException):
        await svc.verify_token(_tamper_signature(token))


def test_unsupported_algorithm_rejected() -> None:
    client = MagicMock(spec=VaultClientPort)

    with pytest.raises(CoreException):
        VaultTransitSigner(client=client, key_name="k", algorithm="HS256")


# ....................... #
# public-key TTL refresh (rotation picked up without a restart)


from datetime import UTC, datetime

import attrs

from forze.base.primitives import bind_time_source


@attrs.define(slots=True)
class _ManualClock:
    t: float = 0.0

    def now(self) -> datetime:
        return datetime(2020, 1, 1, tzinfo=UTC)

    def uuid(self):  # type: ignore[no-untyped-def]
        return uuid4()

    def monotonic(self) -> float:
        return self.t


async def test_public_key_refetched_after_ttl() -> None:
    """Once the TTL elapses the public key is re-fetched, so a rotated Vault key is
    picked up for verification and the JWKS without a process restart."""

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    client = MagicMock(spec=VaultClientPort)
    client.transit_sign = AsyncMock(
        side_effect=lambda _n, data, **_k: private_key.sign(
            data, padding.PKCS1v15(), hashes.SHA256()
        )
    )
    client.transit_public_key = AsyncMock(return_value=_pem(private_key.public_key()))

    clock = _ManualClock()

    with bind_time_source(clock):
        signer = VaultTransitSigner(
            client=client, key_name="jwt", kid="v1", public_key_ttl_seconds=60.0
        )

        await signer.public_jwk()
        assert client.transit_public_key.await_count == 1

        # Within the TTL: still cached.
        clock.t = 30.0
        await signer.public_jwk()
        assert client.transit_public_key.await_count == 1

        # Past the TTL: re-fetched.
        clock.t = 61.0
        await signer.public_jwk()
        assert client.transit_public_key.await_count == 2
