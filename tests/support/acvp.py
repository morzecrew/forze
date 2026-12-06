"""NIST ACVP-Server known-answer vectors for ML-KEM (FIPS 203) and ML-DSA (FIPS 204).

``tests/support/vectors/acvp/`` holds a bounded subset of four ACVP-Server
``internalProjection.json`` files, pulled at :data:`COMMIT`. Each vendored file keeps its
upstream path and the upstream file's SHA-256 under ``source``, and only the fields the
known-answer tests read: never an expanded private key.

What is vendored, and why only that:

- **ML-KEM key generation** (``ml-kem-keygen.json``): seed ``d ‖ z`` to encapsulation key,
  for ML-KEM-768 and 1024. pyca loads a private key from its seed only, so the expanded
  decapsulation key is not checked.
- **ML-KEM decapsulation** (``ml-kem-decap.json``): the ``FIPS203-tr1`` groups whose keys
  are given as seeds, valid and modified ciphertexts alike. The base ``FIPS203`` groups give
  expanded keys, which pyca does not load. Encapsulation is not vendored: pyca draws its
  own randomness and takes no ``m``.
- **ML-DSA key generation** (``ml-dsa-keygen.json``): seed to public key, for ML-DSA-44,
  65 and 87.
- **ML-DSA verification** (``ml-dsa-sigver.json``): the pure external interface, with and
  without a context, and the internal interface with an external mu. HashML-DSA and the
  internal interface over a raw message are not offered by pyca.

The known-answer tests record each file's SHA-256, so a re-pull is a visible diff. When NIST
revises FIPS 203 or 204, or ACVP changes a vector set, re-pull at the new commit and review
every expected value that changed as a finding::

    uv run python -c "from tests.support.acvp import repull; repull('<commit>')"
"""

from __future__ import annotations

import hashlib
import json
import urllib.request
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Final

# ----------------------- #

COMMIT: Final = "c719d09ba78c58c8a2083f0967c23fafb2e088bc"
"""The ACVP-Server commit the vendored vectors were pulled at."""

VECTORS: Final = Path(__file__).with_name("vectors") / "acvp"

_REPOSITORY = "https://github.com/usnistgov/ACVP-Server"
_RAW = "https://raw.githubusercontent.com/usnistgov/ACVP-Server/{commit}/gen-val/json-files"

Doc = dict[str, Any]


# ....................... #


def load(name: str) -> tuple[bytes, Doc]:
    """The raw bytes of a vendored vector file, and the file parsed."""

    raw = (VECTORS / name).read_bytes()

    return raw, json.loads(raw)


# ....................... #


def _groups(doc: Doc, keep: Callable[[Doc], bool]) -> Iterator[Doc]:
    for group in doc["testGroups"]:
        if keep(group):
            yield group


def _project(test: Doc, fields: tuple[str, ...]) -> Doc:
    return {field: test[field] for field in fields if field in test}


def _first_per_reason(tests: list[Doc], count: int) -> list[Doc]:
    picked: dict[str, list[Doc]] = {}

    for test in tests:
        bucket = picked.setdefault(test["reason"], [])

        if len(bucket) < count:
            bucket.append(test)

    return sorted((t for bucket in picked.values() for t in bucket), key=lambda t: t["tcId"])


# ....................... #


def _mlkem_keygen(doc: Doc) -> list[Doc]:
    return [
        {
            "tgId": group["tgId"],
            "parameterSet": group["parameterSet"],
            "tests": [_project(t, ("tcId", "d", "z", "ek")) for t in group["tests"][:5]],
        }
        for group in _groups(doc, lambda g: g["parameterSet"] != "ML-KEM-512")
    ]


def _mlkem_decap(doc: Doc) -> list[Doc]:
    def keep(group: Doc) -> bool:
        return (
            group["function"] == "decapsulation"
            and group["keyFormat"] == "seed"
            and group["parameterSet"] != "ML-KEM-512"
        )

    return [
        {
            "tgId": group["tgId"],
            "parameterSet": group["parameterSet"],
            "tests": [
                _project(t, ("tcId", "reason", "d", "z", "c", "k"))
                for t in _first_per_reason(group["tests"], 2)
            ],
        }
        for group in _groups(doc, keep)
    ]


def _mldsa_keygen(doc: Doc) -> list[Doc]:
    return [
        {
            "tgId": group["tgId"],
            "parameterSet": group["parameterSet"],
            "tests": [_project(t, ("tcId", "seed", "pk")) for t in group["tests"][:3]],
        }
        for group in _groups(doc, lambda g: True)
    ]


def _mldsa_sigver(doc: Doc) -> list[Doc]:
    def interface(group: Doc) -> str | None:
        if group["signatureInterface"] == "external" and group["preHash"] == "pure":
            return "message"

        if group["signatureInterface"] == "internal" and group["externalMu"]:
            return "mu"

        return None

    fields = ("tcId", "testPassed", "reason", "pk", "message", "context", "mu", "signature")
    selected: list[Doc] = []

    for group in _groups(doc, lambda g: interface(g) is not None):
        # Per reason, the test with the shortest message; then the shortest one with an
        # empty context, if none was picked.
        by_size = sorted(group["tests"], key=lambda t: (len(t.get("message", "")), t["tcId"]))
        tests = _first_per_reason(by_size, 1)

        if interface(group) == "message" and all(t.get("context") for t in tests):
            tests.append(next(t for t in by_size if not t.get("context")))

        selected.append(
            {
                "tgId": group["tgId"],
                "parameterSet": group["parameterSet"],
                "input": interface(group),
                "tests": [_project(t, fields) for t in sorted(tests, key=lambda t: t["tcId"])],
            }
        )

    return selected


_SOURCES: Final[dict[str, tuple[str, Callable[[Doc], list[Doc]], str]]] = {
    "ml-kem-keygen.json": (
        "ML-KEM-keyGen-FIPS203",
        _mlkem_keygen,
        "ML-KEM-768 and 1024: the first five tests of each group; d, z and ek only.",
    ),
    "ml-kem-decap.json": (
        "ML-KEM-encapDecap-FIPS203-tr1",
        _mlkem_decap,
        (
            "Decapsulation with seed-format keys, ML-KEM-768 and 1024: the first two tests of "
            "each reason; d, z, c and k only."
        ),
    ),
    "ml-dsa-keygen.json": (
        "ML-DSA-keyGen-FIPS204",
        _mldsa_keygen,
        "ML-DSA-44, 65 and 87: the first three tests of each group; seed and pk only.",
    ),
    "ml-dsa-sigver.json": (
        "ML-DSA-sigVer-FIPS204",
        _mldsa_sigver,
        (
            "The pure external interface and the internal interface with external mu: per "
            "group, the shortest-message test of each reason, plus the shortest one with an "
            "empty context; sk dropped."
        ),
    ),
}


# ....................... #


def repull(commit: str, *, base: str | None = None) -> None:
    """Rewrite every vendored file from ACVP-Server at *commit*.

    *base* replaces the raw GitHub URL of ``gen-val/json-files`` (a ``file://`` URL of a
    local checkout works). Update :data:`COMMIT` and the digests the tests record by hand,
    after reviewing the diff.
    """

    root = base or _RAW.format(commit=commit)

    for name, (folder, select, selection) in _SOURCES.items():
        path = f"gen-val/json-files/{folder}/internalProjection.json"

        with urllib.request.urlopen(f"{root}/{folder}/internalProjection.json") as response:
            raw = response.read()

        doc = json.loads(raw)
        vendored = {
            "source": {
                "repository": _REPOSITORY,
                "commit": commit,
                "path": path,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "selection": selection,
            },
            "algorithm": doc["algorithm"],
            "mode": doc["mode"],
            "revision": doc["revision"],
            "testGroups": select(doc),
        }
        (VECTORS / name).write_text(json.dumps(vendored, indent=2) + "\n", encoding="utf-8")
