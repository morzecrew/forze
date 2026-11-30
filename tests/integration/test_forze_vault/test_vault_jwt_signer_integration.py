"""Integration test: BYOK access-token signing via Vault Transit (real Vault).

The RSA private key never leaves Vault — Forze sends the signing input and gets a
signature back. Verification is local via the published public key / JWKS.
"""

from uuid import uuid4

import pytest

pytest.importorskip("jwt")

import jwt
from jwt import PyJWK

from forze_identity.authn.services import AccessTokenService, jwks_document
from forze_vault import VaultConfig, VaultTransitSigner
from forze_vault.kernel.client import VaultClient

# ----------------------- #

_KEY = "access-token-signing"
_EC_KEY = "access-token-signing-ec"
_ED_KEY = "access-token-signing-ed25519"


@pytest.fixture
async def transit_signer(vault_container):
    container, hvac_client = vault_container

    hvac_client.secrets.transit.create_key(
        name=_KEY,
        key_type="rsa-2048",
        mount_point="transit",
    )

    config = VaultConfig(
        url=container.get_connection_url(),
        token=container.root_token,
        transit_mount="transit",
        verify=False,
    )
    client = VaultClient(config=config)
    await client.initialize()

    try:
        yield VaultTransitSigner(client=client, key_name=_KEY, kid="vault-1")
    finally:
        await client.close()


@pytest.fixture
async def es256_transit_signer(vault_container):
    container, hvac_client = vault_container

    hvac_client.secrets.transit.create_key(
        name=_EC_KEY,
        key_type="ecdsa-p256",
        mount_point="transit",
    )

    config = VaultConfig(
        url=container.get_connection_url(),
        token=container.root_token,
        transit_mount="transit",
        verify=False,
    )
    client = VaultClient(config=config)
    await client.initialize()

    try:
        yield VaultTransitSigner(
            client=client, key_name=_EC_KEY, kid="vault-ec-1", algorithm="ES256"
        )
    finally:
        await client.close()


@pytest.fixture
async def eddsa_transit_signer(vault_container):
    container, hvac_client = vault_container

    hvac_client.secrets.transit.create_key(
        name=_ED_KEY,
        key_type="ed25519",
        mount_point="transit",
    )

    config = VaultConfig(
        url=container.get_connection_url(),
        token=container.root_token,
        transit_mount="transit",
        verify=False,
    )
    client = VaultClient(config=config)
    await client.initialize()

    try:
        yield VaultTransitSigner(
            client=client, key_name=_ED_KEY, kid="vault-ed-1", algorithm="EdDSA"
        )
    finally:
        await client.close()


# ....................... #


@pytest.mark.integration
async def test_vault_signed_token_round_trip(
    transit_signer: VaultTransitSigner,
) -> None:
    svc = AccessTokenService(signer=transit_signer)
    pid = uuid4()

    token = await svc.issue_token(principal_id=pid, tenant_id=uuid4())
    claims = await svc.verify_token(token)

    assert claims["sub"] == str(pid)
    assert "tid" in claims


@pytest.mark.integration
async def test_vault_token_verifiable_via_published_jwks(
    transit_signer: VaultTransitSigner,
) -> None:
    svc = AccessTokenService(signer=transit_signer)
    token = await svc.issue_token(principal_id=uuid4())

    # An external verifier validates using only the JWKS Forze would publish.
    doc = await jwks_document(transit_signer)
    public_key = PyJWK(doc["keys"][0]).key

    claims = jwt.decode(
        token,
        key=public_key,
        algorithms=["RS256"],
        issuer="forze",
        audience="forze",
    )
    assert claims["sub"] is not None


# ....................... #
# ES256 (ECDSA P-256) — the EC private key never leaves Vault either.


@pytest.mark.integration
async def test_vault_es256_signed_token_round_trip(
    es256_transit_signer: VaultTransitSigner,
) -> None:
    svc = AccessTokenService(signer=es256_transit_signer)
    pid = uuid4()

    token = await svc.issue_token(principal_id=pid, tenant_id=uuid4())
    claims = await svc.verify_token(token)

    assert claims["sub"] == str(pid)
    assert jwt.get_unverified_header(token)["alg"] == "ES256"


@pytest.mark.integration
async def test_vault_es256_token_verifiable_via_published_jwks(
    es256_transit_signer: VaultTransitSigner,
) -> None:
    svc = AccessTokenService(signer=es256_transit_signer)
    token = await svc.issue_token(principal_id=uuid4())

    doc = await jwks_document(es256_transit_signer)
    public_key = PyJWK(doc["keys"][0]).key

    claims = jwt.decode(
        token,
        key=public_key,
        algorithms=["ES256"],
        issuer="forze",
        audience="forze",
    )
    assert claims["sub"] is not None


# ....................... #
# EdDSA (Ed25519) — the Ed25519 private key never leaves Vault either.


@pytest.mark.integration
async def test_vault_eddsa_signed_token_round_trip(
    eddsa_transit_signer: VaultTransitSigner,
) -> None:
    svc = AccessTokenService(signer=eddsa_transit_signer)
    pid = uuid4()

    token = await svc.issue_token(principal_id=pid, tenant_id=uuid4())
    claims = await svc.verify_token(token)

    assert claims["sub"] == str(pid)
    assert jwt.get_unverified_header(token)["alg"] == "EdDSA"


@pytest.mark.integration
async def test_vault_eddsa_token_verifiable_via_published_okp_jwk(
    eddsa_transit_signer: VaultTransitSigner,
) -> None:
    svc = AccessTokenService(signer=eddsa_transit_signer)
    token = await svc.issue_token(principal_id=uuid4())

    (jwk,) = (await jwks_document(eddsa_transit_signer))["keys"]
    assert (jwk["kty"], jwk["crv"], jwk["alg"], jwk["kid"]) == (
        "OKP",
        "Ed25519",
        "EdDSA",
        "vault-ed-1",
    )

    claims = jwt.decode(
        token,
        key=PyJWK(jwk).key,
        algorithms=["EdDSA"],
        issuer="forze",
        audience="forze",
    )
    assert claims["sub"] is not None


# ....................... #
# In-place Transit key rotation (``transit/keys/<k>/rotate``)

_ROTATING = pytest.mark.parametrize(
    ("key_type", "algorithm"),
    [("rsa-2048", "RS256"), ("ecdsa-p256", "ES256"), ("ed25519", "EdDSA")],
    ids=["RS256", "ES256", "EdDSA"],
)


@pytest.fixture
async def vault_client(vault_container):
    container, _hvac_client = vault_container
    client = VaultClient(
        config=VaultConfig(
            url=container.get_connection_url(),
            token=container.root_token,
            transit_mount="transit",
            verify=False,
        )
    )
    await client.initialize()

    try:
        yield client
    finally:
        await client.close()


def _fresh_key(vault_container, key_type: str) -> str:
    """A Transit key of its own per test, since rotating it outlives the test."""

    _container, hvac_client = vault_container
    name = f"rotating-{key_type}-{uuid4().hex[:8]}"
    hvac_client.secrets.transit.create_key(name=name, key_type=key_type, mount_point="transit")

    return name


def _rotate(vault_container, name: str) -> None:
    _container, hvac_client = vault_container
    hvac_client.secrets.transit.rotate_key(name=name, mount_point="transit")


@pytest.mark.integration
@_ROTATING
async def test_vault_token_issued_right_after_a_rotation_verifies(
    vault_container, vault_client: VaultClient, key_type: str, algorithm: str
) -> None:
    name = _fresh_key(vault_container, key_type)
    signer = VaultTransitSigner(client=vault_client, key_name=name, kid=name, algorithm=algorithm)
    svc = AccessTokenService(signer=signer)
    await svc.verify_token(await svc.issue_token(principal_id=uuid4()))  # holds v1

    _rotate(vault_container, name)
    token = await svc.issue_token(principal_id=uuid4())

    assert (await svc.verify_token(token))["sub"]
    (jwk,) = (await jwks_document(signer))["keys"]
    assert jwt.decode(
        token, key=PyJWK(jwk).key, algorithms=[algorithm], issuer="forze", audience="forze"
    )


@pytest.mark.integration
@_ROTATING
async def test_vault_pinned_versions_overlap_an_in_place_rotation(
    vault_container, vault_client: VaultClient, key_type: str, algorithm: str
) -> None:
    name = _fresh_key(vault_container, key_type)

    def pinned(version: int) -> VaultTransitSigner:
        return VaultTransitSigner(
            client=vault_client,
            key_name=name,
            kid=f"{name}-{version}",
            algorithm=algorithm,
            key_version=version,
        )

    v1_token = await AccessTokenService(signer=pinned(1)).issue_token(principal_id=uuid4())

    _rotate(vault_container, name)
    svc = AccessTokenService(signer=pinned(2), additional_verifiers=(pinned(1),))
    v2_token = await svc.issue_token(principal_id=uuid4())

    assert (await svc.verify_token(v1_token))["sub"]
    assert (await svc.verify_token(v2_token))["sub"]
    assert jwt.get_unverified_header(v2_token)["kid"] == f"{name}-2"
    # The two versions are distinct keys: v1's key does not verify a v2 token.
    with pytest.raises(jwt.InvalidSignatureError):
        jwt.decode(
            v2_token,
            key=await pinned(1).verification_key(),
            algorithms=[algorithm],
            audience="forze",
        )
