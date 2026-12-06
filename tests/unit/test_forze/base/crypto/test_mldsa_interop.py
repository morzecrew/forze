"""ML-DSA through the typed keys agrees with a second implementation, PyCryptodome.

PyCryptodome is no dependency of forze. The scheduled ``crypto-interop`` workflow installs
a release with ML-DSA (4.7 or later) and runs this module; anywhere else it is a skip,
reported as one.
"""

from __future__ import annotations

import pytest

from forze.base.crypto.mldsa import MlDsaSigningKey, MlDsaVerifyingKey

MLDSA = pytest.importorskip(
    "Crypto.PublicKey.MLDSA", reason="PyCryptodome with ML-DSA (4.7 or later) is not installed"
)
pycryptodome_mldsa = pytest.importorskip("Crypto.Signature.mldsa")

# ----------------------- #

_PARAMETERS = {
    "ml-dsa-44": MLDSA.ML_DSA_44,
    "ml-dsa-65": MLDSA.ML_DSA_65,
    "ml-dsa-87": MLDSA.ML_DSA_87,
}
_SEED = bytes(range(32))
_CONTEXTS = pytest.mark.parametrize("context", [b"", b"forze"], ids=["empty", "context"])


# ....................... #


@pytest.mark.parametrize("parameter_set", sorted(_PARAMETERS))
def test_one_seed_gives_one_public_key(parameter_set: str) -> None:
    ours = MlDsaSigningKey.from_seed(parameter_set, _SEED)  # type: ignore[arg-type]
    theirs = MLDSA.construct(param_set=_PARAMETERS[parameter_set], seed=_SEED)

    assert ours.verifying_key().public_bytes() == theirs.pk


@_CONTEXTS
@pytest.mark.parametrize("parameter_set", sorted(_PARAMETERS))
def test_a_signature_verifies_in_pycryptodome(parameter_set: str, context: bytes) -> None:
    key = MlDsaSigningKey.from_seed(parameter_set, _SEED)  # type: ignore[arg-type]
    signature = key.sign(b"message", context=context)
    public = MLDSA.construct(
        param_set=_PARAMETERS[parameter_set], pk=key.verifying_key().public_bytes()
    )

    pycryptodome_mldsa.new(public, context=context or None).verify(b"message", signature)


@_CONTEXTS
@pytest.mark.parametrize("parameter_set", sorted(_PARAMETERS))
def test_a_pycryptodome_signature_verifies(parameter_set: str, context: bytes) -> None:
    theirs = MLDSA.construct(param_set=_PARAMETERS[parameter_set], seed=_SEED)
    signature = pycryptodome_mldsa.new(theirs, context=context or None).sign(b"message")
    public = MlDsaVerifyingKey.from_public_bytes(parameter_set, theirs.pk)  # type: ignore[arg-type]

    public.verify(signature, b"message", context=context)


@pytest.mark.parametrize("parameter_set", sorted(_PARAMETERS))
def test_one_message_gives_one_mu(parameter_set: str) -> None:
    ours = MlDsaSigningKey.from_seed(parameter_set, _SEED).verifying_key()  # type: ignore[arg-type]
    hasher = ours.mu_hasher(context=b"forze")
    hasher.update(b"message")

    theirs = pycryptodome_mldsa.MLDSAMuHash(
        MLDSA.construct(param_set=_PARAMETERS[parameter_set], pk=ours.public_bytes()),
        data=b"message",
        context=b"forze",
    )

    assert hasher.finalize() == theirs.digest()
