"""ML-DSA (FIPS 204) known answers from NIST ACVP vectors, through the typed keys.

Key generation from a seed and verification are deterministic and checked byte for byte;
signing is hedged, so it is checked by verifying (in ``test_mldsa.py``), never against a
vector. Running the vectors through :mod:`forze.base.crypto.mldsa` checks its size table
against real keys and signatures too. The vendored subset and its provenance are described
in :mod:`tests.support.acvp`.
"""

from __future__ import annotations

import hashlib
from typing import Any

import pytest

from forze.base.crypto.mldsa import MlDsaSigningKey, MlDsaVerifyingKey
from forze.base.exceptions import CoreException
from tests.support.acvp import COMMIT, load

# ----------------------- #

_FILES = {
    "ml-dsa-keygen.json": "c4f4827cb287b437a19bdb1d5fb3fe1b5fa0492ec22b2d56674136ae79e4f466",
    "ml-dsa-sigver.json": "ed813672cd144f144165493db3060703665fa97a9a2b57026e3eb67a0416d86e",
}
"""SHA-256 of each vendored file: a re-pull changes these, so it is a visible diff."""


def _cases(name: str) -> list[Any]:
    _, doc = load(name)

    return [
        pytest.param(group, test, id=f"{group['parameterSet']}-{test['tcId']}")
        for group in doc["testGroups"]
        for test in group["tests"]
    ]


# ....................... #


@pytest.mark.parametrize("name", sorted(_FILES))
def test_the_vendored_vectors_match_their_recorded_digests(name: str) -> None:
    raw, doc = load(name)

    assert hashlib.sha256(raw).hexdigest() == _FILES[name]
    assert doc["source"]["commit"] == COMMIT


def test_the_verification_vectors_cover_both_interfaces_and_an_empty_context() -> None:
    _, doc = load("ml-dsa-sigver.json")
    groups = doc["testGroups"]

    assert {(g["parameterSet"], g["input"]) for g in groups} == {
        (p, i) for p in ("ML-DSA-44", "ML-DSA-65", "ML-DSA-87") for i in ("message", "mu")
    }

    for group in groups:
        assert {t["testPassed"] for t in group["tests"]} == {True, False}

        if group["input"] == "message":
            assert any(t["context"] == "" for t in group["tests"])
            assert any(t["context"] != "" for t in group["tests"])


@pytest.mark.parametrize(("group", "test"), _cases("ml-dsa-keygen.json"))
def test_a_seed_generates_the_known_public_key(group: dict[str, Any], test: dict[str, str]) -> None:
    key = MlDsaSigningKey.from_seed(group["parameterSet"].lower(), bytes.fromhex(test["seed"]))

    assert key.verifying_key().public_bytes() == bytes.fromhex(test["pk"])
    assert key.seed() == bytes.fromhex(test["seed"])


@pytest.mark.parametrize(("group", "test"), _cases("ml-dsa-sigver.json"))
def test_verification_gives_the_known_verdict(group: dict[str, Any], test: dict[str, Any]) -> None:
    key = MlDsaVerifyingKey.from_public_bytes(
        group["parameterSet"].lower(), bytes.fromhex(test["pk"])
    )
    signature = bytes.fromhex(test["signature"])

    def verify() -> None:
        if group["input"] == "mu":
            key.verify_mu(signature, bytes.fromhex(test["mu"]))

        else:
            key.verify(
                signature, bytes.fromhex(test["message"]), context=bytes.fromhex(test["context"])
            )

    if test["testPassed"]:
        verify()

    else:
        with pytest.raises(CoreException) as excinfo:
            verify()

        assert excinfo.value.code == "core.crypto.signature_invalid"
