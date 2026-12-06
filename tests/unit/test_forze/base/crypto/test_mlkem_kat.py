"""ML-KEM (FIPS 203) known answers from NIST ACVP vectors, on the installed backend.

forze wraps no ML-KEM, so these call ``cryptography`` directly: they show that the backend
the self-test gates computes FIPS 203, not only that it agrees with itself. The vendored
subset and its provenance are described in :mod:`tests.support.acvp`.
"""

from __future__ import annotations

import hashlib
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric import mlkem

from tests.support.acvp import COMMIT, load

# ----------------------- #

_FILES = {
    "ml-kem-keygen.json": "0a5e6dc61953471c4fac346fc6ce146301e1a255d8809752117e7a1651c4b8c6",
    "ml-kem-decap.json": "2fa840102d18b358d81e1802dac52973dbbc6d69a192ec3ed480871070eea814",
}
"""SHA-256 of each vendored file: a re-pull changes these, so it is a visible diff."""

_PRIVATE: dict[str, Any] = {
    "ML-KEM-768": mlkem.MLKEM768PrivateKey,
    "ML-KEM-1024": mlkem.MLKEM1024PrivateKey,
}


def _cases(name: str) -> list[Any]:
    _, doc = load(name)

    return [
        pytest.param(group["parameterSet"], test, id=f"{group['parameterSet']}-{test['tcId']}")
        for group in doc["testGroups"]
        for test in group["tests"]
    ]


def _key(parameter_set: str, test: dict[str, str]) -> Any:
    return _PRIVATE[parameter_set].from_seed_bytes(bytes.fromhex(test["d"] + test["z"]))


# ....................... #


@pytest.mark.parametrize("name", sorted(_FILES))
def test_the_vendored_vectors_match_their_recorded_digests(name: str) -> None:
    raw, doc = load(name)

    assert hashlib.sha256(raw).hexdigest() == _FILES[name]
    assert doc["source"]["commit"] == COMMIT


def test_the_decapsulation_vectors_cover_modified_ciphertexts() -> None:
    _, doc = load("ml-kem-decap.json")

    for group in doc["testGroups"]:
        assert {test["reason"] for test in group["tests"]} == {
            "valid decapsulation",
            "modified ciphertext",
            "decrypt pass decapsulation fail",
        }


@pytest.mark.parametrize(("parameter_set", "test"), _cases("ml-kem-keygen.json"))
def test_a_seed_generates_the_known_encapsulation_key(
    parameter_set: str, test: dict[str, str]
) -> None:
    public = _key(parameter_set, test).public_key().public_bytes_raw()

    assert public == bytes.fromhex(test["ek"])


@pytest.mark.parametrize(("parameter_set", "test"), _cases("ml-kem-decap.json"))
def test_decapsulation_gives_the_known_secret(parameter_set: str, test: dict[str, str]) -> None:
    secret = _key(parameter_set, test).decapsulate(bytes.fromhex(test["c"]))

    assert secret == bytes.fromhex(test["k"])


@pytest.mark.parametrize("parameter_set", sorted(_PRIVATE))
def test_a_wrong_length_ciphertext_raises_and_a_modified_one_does_not(parameter_set: str) -> None:
    key = _PRIVATE[parameter_set].generate()
    secret, ciphertext = key.public_key().encapsulate()

    with pytest.raises(ValueError):
        key.decapsulate(ciphertext[:-1])

    other = key.decapsulate(bytes([ciphertext[0] ^ 1]) + ciphertext[1:])

    assert len(other) == 32
    assert other != secret
