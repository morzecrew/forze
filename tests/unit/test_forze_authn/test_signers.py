"""Tests for pluggable JWT signers (HS256 / asymmetric) and JWKS production."""

from __future__ import annotations

import secrets
from datetime import UTC, datetime
from uuid import uuid4

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa
from jwt import PyJWK

from forze.base.exceptions import CoreException, ExceptionKind
from forze_identity.authn import AuthnKernelConfig, build_authn_shared_services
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


@pytest.mark.parametrize("key_size", [1024, 2047])
def test_an_rsa_key_under_2048_bits_is_refused(key_size: int) -> None:
    key = rsa.generate_private_key(public_exponent=65537, key_size=key_size)

    with pytest.raises(CoreException) as caught:
        LocalAsymmetricSigner(private_key=key, algorithm="RS256")

    assert caught.value.kind is ExceptionKind.CONFIGURATION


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


# ....................... #
# HS256 key ids


def _hs(kid: str | None = None) -> Hs256Signer:
    return Hs256Signer(secret=secrets.token_bytes(32), kid=kid)


def _kidless_token_from_an_earlier_release(signer: Hs256Signer) -> str:
    """A token as releases before ``Hs256Signer.kid`` minted it: no ``kid`` in the header."""

    now = int(datetime.now(UTC).timestamp())
    token = jwt.encode(
        {"iss": "it", "aud": "api", "sub": str(uuid4()), "iat": now, "exp": now + 900},
        signer.secret,
        algorithm="HS256",
        headers={"typ": "JWT"},
    )
    assert "kid" not in jwt.get_unverified_header(token)

    return token


async def _refused(svc: AccessTokenService, token: str) -> None:
    with pytest.raises(CoreException) as excinfo:
        await svc.verify_token(token)

    assert excinfo.value.code == "invalid_access_token"


async def test_a_kidless_hs256_signer_issues_and_verifies_as_before() -> None:
    old = Hs256Signer(secret=secrets.token_bytes(32))  # as configured before kid existed
    svc = _svc(old)

    token = await svc.issue_token(principal_id=uuid4())

    assert jwt.get_unverified_header(token) == {"alg": "HS256", "typ": "JWT"}
    assert (await svc.verify_token(token))["sub"]
    assert (await svc.verify_token(_kidless_token_from_an_earlier_release(old)))["sub"]


async def test_hs256_kid_is_written_to_the_header_and_selects_the_secret() -> None:
    signer = _hs("h2")
    token = await _svc(signer).issue_token(principal_id=uuid4())

    assert jwt.get_unverified_header(token)["kid"] == "h2"
    await _refused(_svc(_hs("h2")), token)  # same kid, another secret


async def test_an_hs256_secret_rotates_with_an_overlap() -> None:
    """A planned rotation: the new secret issues under a kid, the old one verifies the tokens
    issued before it, and the next rotation goes kid to kid."""

    old, h2 = _hs(), _hs("h2")
    before = _kidless_token_from_an_earlier_release(old)
    issued_by_old = await _svc(old).issue_token(principal_id=uuid4())

    # On a fleet, every process first learns the new key while the old one still issues.
    staged = AccessTokenService(signer=old, config=_CFG, additional_verifiers=(h2,))

    overlap = AccessTokenService(signer=h2, config=_CFG, additional_verifiers=(old,))
    during = await overlap.issue_token(principal_id=uuid4())

    assert jwt.get_unverified_header(during)["kid"] == "h2"
    for token in (before, issued_by_old, during):
        assert (await overlap.verify_token(token))["sub"]
        assert (await staged.verify_token(token))["sub"]

    # The overlap is over: the old secret is dropped.
    settled = _svc(h2)
    assert (await settled.verify_token(during))["sub"]
    await _refused(settled, before)
    await _refused(settled, issued_by_old)

    # The next rotation: h3 issues, h2 verifies.
    h3 = _hs("h3")
    next_overlap = AccessTokenService(signer=h3, config=_CFG, additional_verifiers=(h2,))
    after = await next_overlap.issue_token(principal_id=uuid4())

    assert (await next_overlap.verify_token(during))["sub"]
    assert (await next_overlap.verify_token(after))["sub"]
    await _refused(next_overlap, before)


async def test_a_kidless_token_verifies_under_a_kid_issuer_with_no_kidless_verifier() -> None:
    issuer = _hs("h1")

    assert (await _svc(issuer).verify_token(_kidless_token_from_an_earlier_release(issuer)))["sub"]


async def test_a_kidless_token_verifies_under_the_kidless_verifier_not_the_kid_issuer() -> None:
    old, issuer = _hs(), _hs("h2")
    svc = AccessTokenService(signer=issuer, config=_CFG, additional_verifiers=(old,))

    assert (await svc.verify_token(_kidless_token_from_an_earlier_release(old)))["sub"]
    await _refused(svc, _kidless_token_from_an_earlier_release(issuer))


@pytest.mark.parametrize(
    ("issuer", "verifiers"),
    [
        pytest.param(lambda: _hs(), lambda: (_hs(),), id="kidless-issuer-and-verifier"),
        pytest.param(lambda: _hs("h2"), lambda: (_hs(), _hs()), id="two-kidless-verifiers"),
        pytest.param(
            lambda: _hs(),
            lambda: (LocalAsymmetricSigner(private_key=_EC, algorithm="ES256"),),
            id="kidless-hs256-and-es256",
        ),
    ],
)
def test_two_kidless_signers_are_refused(issuer, verifiers) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(CoreException, match="no kid") as excinfo:
        AccessTokenService(signer=issuer(), config=_CFG, additional_verifiers=verifiers())

    assert excinfo.value.kind is ExceptionKind.CONFIGURATION


@pytest.mark.parametrize(
    ("issuer", "verifiers"),
    [
        pytest.param(lambda: _hs("h1"), lambda: (_hs("h1"),), id="issuer-and-verifier"),
        pytest.param(lambda: _hs("h3"), lambda: (_hs("h1"), _hs("h1")), id="two-verifiers"),
        pytest.param(
            lambda: LocalAsymmetricSigner(private_key=_RSA, algorithm="RS256", kid="k1"),
            lambda: (_hs("k1"),),
            id="rs256-and-hs256",
        ),
    ],
)
def test_two_signers_sharing_a_kid_are_refused(issuer, verifiers) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(CoreException, match="share the kid") as excinfo:
        AccessTokenService(signer=issuer(), config=_CFG, additional_verifiers=verifiers())

    assert excinfo.value.kind is ExceptionKind.CONFIGURATION


async def test_an_hs256_token_is_refused_by_an_rs256_verifier_with_its_kid() -> None:
    token = await _svc(_hs("k1")).issue_token(principal_id=uuid4())
    rs256 = LocalAsymmetricSigner(private_key=_RSA, algorithm="RS256", kid="k1")

    await _refused(_svc(rs256), token)


@pytest.mark.parametrize("kid", ["", 1, b"h1"])
def test_an_hs256_kid_must_be_a_non_empty_string(kid: object) -> None:
    with pytest.raises(CoreException) as excinfo:
        Hs256Signer(secret=secrets.token_bytes(32), kid=kid)  # type: ignore[arg-type]

    assert excinfo.value.kind is ExceptionKind.CONFIGURATION


async def test_a_kid_hs256_signer_publishes_nothing() -> None:
    assert await jwks_document(_hs("h2")) == {"keys": []}


def test_the_kernel_builds_an_hs256_overlap_and_refuses_two_kidless_signers() -> None:
    old, new = secrets.token_bytes(32), secrets.token_bytes(32)

    overlap = build_authn_shared_services(
        AuthnKernelConfig(
            access_token_signer=Hs256Signer(secret=new, kid="h2"),
            access_token_verifiers=(Hs256Signer(secret=old),),
        )
    )
    assert overlap.access_svc is not None

    with pytest.raises(CoreException, match="no kid"):
        build_authn_shared_services(
            AuthnKernelConfig(
                access_token_secret=new,
                access_token_verifiers=(Hs256Signer(secret=old),),
            )
        )
