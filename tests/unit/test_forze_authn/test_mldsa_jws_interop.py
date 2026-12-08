"""ML-DSA access tokens agree with a second implementation, PyCryptodome.

A token ``MlDsaSigner`` issues verifies in PyCryptodome from its ``AKP`` JWK alone, over the
exact signing input with the empty context, and a token PyCryptodome signs verifies in forze.
PyCryptodome is no dependency of forze. The scheduled ``crypto-interop`` workflow installs a
release with ML-DSA (4.7 or later) and runs this module; anywhere else it is a skip, reported as
one.
"""

from __future__ import annotations

import base64
import json
from uuid import uuid4

import pytest

from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.primitives import utcnow
from forze_identity.authn.services import AccessTokenConfig, AccessTokenService, MlDsaSigner

MLDSA = pytest.importorskip(
    "Crypto.PublicKey.MLDSA", reason="PyCryptodome with ML-DSA (4.7 or later) is not installed"
)
pycryptodome_mldsa = pytest.importorskip("Crypto.Signature.mldsa")

pytestmark = pytest.mark.unit

# ----------------------- #

_PARAMETERS = {
    "ML-DSA-44": MLDSA.ML_DSA_44,
    "ML-DSA-65": MLDSA.ML_DSA_65,
    "ML-DSA-87": MLDSA.ML_DSA_87,
}
_ALGORITHMS = pytest.mark.parametrize("algorithm", sorted(_PARAMETERS))
_SEED = bytes(range(32))


def _service(algorithm: str) -> AccessTokenService:
    key = MlDsaSigningKey.from_seed(algorithm.lower(), _SEED)  # type: ignore[arg-type]

    return AccessTokenService(
        signer=MlDsaSigner(signing_key=key, kid="m1"),
        config=AccessTokenConfig(issuer="it", audience="api"),
    )


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _unb64(segment: str) -> bytes:
    return base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4))


def _their_token(algorithm: str, *, context: bytes | None = None) -> str:
    """A token PyCryptodome signs with the key forze's signer holds."""

    now = int(utcnow().timestamp())
    header = {"alg": algorithm, "typ": "JWT", "kid": "m1"}
    claims = {"iss": "it", "aud": "api", "sub": str(uuid4()), "iat": now, "exp": now + 600}
    signing_input = f"{_b64(json.dumps(header).encode())}.{_b64(json.dumps(claims).encode())}"
    key = MLDSA.construct(param_set=_PARAMETERS[algorithm], seed=_SEED)
    signature = pycryptodome_mldsa.new(key, context=context).sign(signing_input.encode())

    return f"{signing_input}.{_b64(signature)}"


# ....................... #


@_ALGORITHMS
async def test_a_forze_token_verifies_in_pycryptodome_from_the_jwk(algorithm: str) -> None:
    service = _service(algorithm)
    token = await service.issue_token(principal_id=uuid4())
    jwk = await service.signer.public_jwk()
    assert jwk is not None
    signing_input, _, signature = token.rpartition(".")
    theirs = MLDSA.construct(param_set=_PARAMETERS[jwk["alg"]], pk=_unb64(jwk["pub"]))

    pycryptodome_mldsa.new(theirs).verify(signing_input.encode(), _unb64(signature))

    with pytest.raises(ValueError):
        pycryptodome_mldsa.new(theirs, context=b"forze").verify(
            signing_input.encode(), _unb64(signature)
        )


@_ALGORITHMS
async def test_the_jwk_pub_is_the_raw_public_key(algorithm: str) -> None:
    jwk = await _service(algorithm).signer.public_jwk()
    assert jwk is not None

    assert _unb64(jwk["pub"]) == MLDSA.construct(param_set=_PARAMETERS[algorithm], seed=_SEED).pk


@_ALGORITHMS
async def test_a_pycryptodome_token_verifies_in_forze(algorithm: str) -> None:
    claims = await _service(algorithm).verify_token(_their_token(algorithm))

    assert claims["iss"] == "it"


@_ALGORITHMS
async def test_a_pycryptodome_signature_with_a_context_is_refused(algorithm: str) -> None:
    from forze.base.exceptions import CoreException

    with pytest.raises(CoreException) as caught:
        await _service(algorithm).verify_token(_their_token(algorithm, context=b"forze"))

    assert caught.value.code == "invalid_access_token"
