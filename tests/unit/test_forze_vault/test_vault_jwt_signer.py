"""Unit tests for the Vault Transit JWT signer (real RSA key, mocked Vault transport)."""

import asyncio
import base64
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("jwt")

import jwt
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, padding, rsa
from jwt import PyJWK
from jwt.utils import der_to_raw_signature

from forze.base.exceptions import CoreException
from forze_identity.authn.services import AccessTokenService, jwks_document
from forze_vault import VaultTransitSigner
from forze_vault.kernel.client import VaultClient, VaultClientPort, VaultConfig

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
    return public_key.public_bytes(  # type: ignore[attr-defined]
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")


def _signer_with_real_key(kid: str | None = "v1") -> tuple[VaultTransitSigner, MagicMock]:
    """A VaultTransitSigner whose mocked client signs with a real in-test RSA key."""

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    async def _sign(_name: str, data: bytes, **_kw: object) -> bytes:
        return private_key.sign(data, padding.PKCS1v15(), hashes.SHA256())

    client = MagicMock(spec=VaultClientPort)
    client.transit_sign = AsyncMock(side_effect=_sign)
    client.transit_public_key_versioned = AsyncMock(
        return_value=(_pem(private_key.public_key()), 1)
    )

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
    client.transit_public_key_versioned = AsyncMock(
        return_value=(_pem(private_key.public_key()), 1)
    )

    signer = VaultTransitSigner(client=client, key_name="jwt-ec", kid=kid, algorithm="ES256")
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

    assert client.transit_public_key_versioned.await_count == 1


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
        "key_version": 1,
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
    client.transit_public_key_versioned = AsyncMock(
        return_value=(base64.b64encode(raw).decode("ascii"), 1)
    )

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
        "key_version": 1,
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
    client.transit_public_key_versioned = AsyncMock(
        return_value=(_pem(private_key.public_key()), 1)
    )

    clock = _ManualClock()

    with bind_time_source(clock):
        signer = VaultTransitSigner(
            client=client, key_name="jwt", kid="v1", public_key_ttl_seconds=60.0
        )

        await signer.public_jwk()
        assert client.transit_public_key_versioned.await_count == 1

        # Within the TTL: still cached.
        clock.t = 30.0
        await signer.public_jwk()
        assert client.transit_public_key_versioned.await_count == 1

        # Past the TTL: re-fetched.
        clock.t = 61.0
        await signer.public_jwk()
        assert client.transit_public_key_versioned.await_count == 2


# ....................... #
# In-place Transit key rotation


def _rsa_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@attrs.define(slots=True)
class _RotatingTransit:
    """A fake Transit RSA key that rotates in place, as ``transit/keys/<k>/rotate`` does.

    Signs with the requested ``key_version`` (the latest when none is given) and serves
    any version's public key, so a signer that signs with one version while holding
    another fails its own verification.
    """

    versions: list[rsa.RSAPrivateKey] = attrs.field(factory=lambda: [_rsa_key()])
    public_key_reads: int = 0

    def rotate(self) -> None:
        self.versions.append(_rsa_key())

    def _resolve(self, key_version: int | None) -> int:
        return len(self.versions) if key_version is None else key_version

    async def transit_sign(
        self, _name: str, data: bytes, *, key_version: int | None = None, **_kw: object
    ) -> bytes:
        private_key = self.versions[self._resolve(key_version) - 1]
        return private_key.sign(data, padding.PKCS1v15(), hashes.SHA256())

    async def transit_public_key_versioned(
        self, _name: str, *, key_version: int | None = None
    ) -> tuple[str, int]:
        self.public_key_reads += 1
        version = self._resolve(key_version)
        return _pem(self.versions[version - 1].public_key()), version


def _rotating_signer(transit: _RotatingTransit, **kw: Any) -> VaultTransitSigner:
    return VaultTransitSigner(client=transit, key_name="jwt", **kw)  # type: ignore[arg-type]


async def test_token_issued_after_a_rotation_verifies_within_the_ttl() -> None:
    """After an in-place rotation the signer keeps signing with the version it holds,
    so every token it issues still verifies (and matches its JWKS) until the TTL."""

    transit = _RotatingTransit()
    signer = _rotating_signer(transit, kid="jwt")
    svc = AccessTokenService(signer=signer)
    await signer.public_jwk()  # holds v1

    transit.rotate()  # Vault's latest is now v2; the cache still holds v1
    token = await svc.issue_token(principal_id=uuid4())

    assert (await svc.verify_token(token))["sub"]
    jwks_key = PyJWK((await jwks_document(signer))["keys"][0]).key
    assert jwt.decode(token, key=jwks_key, algorithms=["RS256"], audience="forze")


async def test_signing_and_verification_move_to_the_new_version_together() -> None:
    transit = _RotatingTransit()
    clock = _ManualClock()

    with bind_time_source(clock):
        signer = _rotating_signer(transit, kid="jwt", public_key_ttl_seconds=60.0)
        svc = AccessTokenService(signer=signer)
        await svc.verify_token(await svc.issue_token(principal_id=uuid4()))

        transit.rotate()
        clock.t = 61.0  # past the TTL: the signer re-reads and now holds v2
        token = await svc.issue_token(principal_id=uuid4())

        assert (await svc.verify_token(token))["sub"]
        assert jwt.decode(
            token,
            key=transit.versions[1].public_key(),
            algorithms=["RS256"],
            audience="forze",
            options={"verify_exp": False},  # the manual clock issues tokens dated 2020
        )


async def test_pinned_versions_overlap_an_in_place_rotation() -> None:
    """Pinned versions with distinct ``kid``s keep a token from the previous version
    verifiable after the rotation, while new tokens are signed with the new one."""

    transit = _RotatingTransit()
    old = _rotating_signer(transit, kid="jwt-1", key_version=1)
    old_token = await AccessTokenService(signer=old).issue_token(principal_id=uuid4())

    transit.rotate()
    new = _rotating_signer(transit, kid="jwt-2", key_version=2)
    svc = AccessTokenService(signer=new, additional_verifiers=(old,))
    new_token = await svc.issue_token(principal_id=uuid4())

    assert (await svc.verify_token(old_token))["sub"]
    assert (await svc.verify_token(new_token))["sub"]
    assert jwt.decode(
        new_token, key=transit.versions[1].public_key(), algorithms=["RS256"], audience="forze"
    )
    assert [k["kid"] for k in (await jwks_document(new, old))["keys"]] == ["jwt-2", "jwt-1"]


async def test_a_pinned_version_is_read_once_regardless_of_the_ttl() -> None:
    transit = _RotatingTransit()
    clock = _ManualClock()

    with bind_time_source(clock):
        signer = _rotating_signer(transit, key_version=1, public_key_ttl_seconds=60.0)
        await signer.public_jwk()

        transit.rotate()
        clock.t = 10_000.0
        await signer.public_jwk()
        await signer.sign(b"input")

    assert transit.public_key_reads == 1


@pytest.mark.parametrize("version", [0, -1])
def test_a_key_version_below_one_is_refused(version: int) -> None:
    with pytest.raises(CoreException, match="key_version") as ei:
        VaultTransitSigner(
            client=MagicMock(spec=VaultClientPort), key_name="k", key_version=version
        )

    assert ei.value.kind == "configuration"


# ....................... #
# Client: versioned public-key read and pinned signing (mocked hvac)


def _client_with(mock_hvac: MagicMock) -> VaultClient:
    client = VaultClient(config=VaultConfig(url="http://127.0.0.1:8200", token="t"))
    client._client = mock_hvac
    return client


def _read_key_response() -> dict[str, Any]:
    return {
        "data": {
            "latest_version": 2,
            "keys": {"1": {"public_key": "pem-1"}, "2": {"public_key": "pem-2"}},
        }
    }


async def test_client_reads_the_latest_or_the_requested_public_key_version() -> None:
    mock_hvac = MagicMock()
    mock_hvac.secrets.transit.read_key.return_value = _read_key_response()
    client = _client_with(mock_hvac)

    assert await client.transit_public_key_versioned("k") == ("pem-2", 2)
    assert await client.transit_public_key_versioned("k", key_version=1) == ("pem-1", 1)
    assert await client.transit_public_key("k") == "pem-2"


async def test_client_refuses_a_missing_public_key_version() -> None:
    mock_hvac = MagicMock()
    mock_hvac.secrets.transit.read_key.return_value = _read_key_response()

    with pytest.raises(CoreException, match="No version 3") as ei:
        await _client_with(mock_hvac).transit_public_key_versioned("k", key_version=3)

    assert ei.value.kind == "not_found"


@pytest.mark.parametrize(
    "data",
    [
        {"keys": {"1": {"public_key": "pem-1"}}},
        {"latest_version": 1, "keys": {"1": {}}},
        {"latest_version": 1, "keys": ["pem-1"]},
    ],
    ids=["no-latest-version", "no-public-key", "keys-not-a-mapping"],
)
async def test_client_refuses_a_response_without_a_readable_public_key(
    data: dict[str, Any],
) -> None:
    mock_hvac = MagicMock()
    mock_hvac.secrets.transit.read_key.return_value = {"data": data}

    with pytest.raises(CoreException, match="no readable public key") as ei:
        await _client_with(mock_hvac).transit_public_key_versioned("k")

    assert ei.value.kind == "infrastructure"


@pytest.mark.parametrize(("key_version", "sent"), [(None, {}), (2, {"key_version": 2})])
async def test_client_sends_key_version_only_when_pinned(
    key_version: int | None, sent: dict[str, int]
) -> None:
    mock_hvac = MagicMock()
    signature = base64.b64encode(b"sig").decode()
    mock_hvac.secrets.transit.sign_data.return_value = {
        "data": {"signature": f"vault:v2:{signature}"}
    }

    raw = await _client_with(mock_hvac).transit_sign("k", b"data", key_version=key_version)

    assert raw == b"sig"
    kwargs = mock_hvac.secrets.transit.sign_data.call_args.kwargs
    assert {k: v for k, v in kwargs.items() if k == "key_version"} == sent


async def test_concurrent_first_reads_fetch_the_public_key_once() -> None:
    signer, client = _signer_with_real_key()
    held = client.transit_public_key_versioned.return_value
    release = asyncio.Event()

    async def _slow_fetch(*_args: object, **_kwargs: object) -> tuple[str, int]:
        await release.wait()
        return held

    client.transit_public_key_versioned = AsyncMock(side_effect=_slow_fetch)
    first = asyncio.create_task(signer.verification_key())
    second = asyncio.create_task(signer.verification_key())
    await asyncio.sleep(0)
    release.set()

    assert await first is await second
    assert client.transit_public_key_versioned.await_count == 1
