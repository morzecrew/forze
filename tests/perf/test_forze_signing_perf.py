"""Local signing and verification: what one signature costs, per suite.

Perf tier (``@pytest.mark.perf``): excluded from ``just test``; run via ``just perf``.

What is measured, in process, with no executor bound (``run_cpu`` runs inline):

- ``test_local_sign_benchmark``: :meth:`LocalSigner.sign` of a framed 1 KiB message.
- ``test_pyca_verify_benchmark``: :meth:`PyCaVerifier.verify` of one signature over it, which
  loads the public key from its raw bytes on every call.
- ``test_signature_set_verify_benchmark``: :meth:`SignatureVerifier.verify` of a one-signature
  set: framing, resolution, the policy and the native check.

These set ``max_concurrent`` and a remote timeout from measurements, not guesses.

Run only these benchmarks::

    just perf tests/perf/test_forze_signing_perf.py
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from forze.application.contracts.crypto.signing import (
    Keyset,
    KeysetEntry,
    SignaturePolicy,
    SignatureRequirement,
)
from forze.application.integrations.crypto.signing import PyCaVerifier, SignatureVerifier
from forze.base.crypto.signatures import signed_message
from forze_kms.local import LocalSigner, PrivateKeyFile
from forze_kms.local import key_file as key_file_module

# ----------------------- #

_SUITES = ["fzsig1/ml-dsa-65", "fzsig1/ml-dsa-87", "fzsig1/ed25519"]
_DOMAIN = "forze.perf.artifact/v1"
_PAYLOAD = bytes(range(256)) * 4


def _signer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str) -> LocalSigner:
    monkeypatch.setattr(key_file_module, "_FLOOR", (1, 1, 8))
    key_file = PrivateKeyFile(tmp_path / "signing.key", iterations=1, lanes=1, memory_kib=8)
    key_file.create("perf passphrase", suite=suite, version="v1")

    return LocalSigner.unlocked(key_file, "perf passphrase", version="v1")


def _keyset(signer: LocalSigner) -> Keyset:
    family = "ed25519" if signer.suite.endswith("ed25519") else "ml-dsa"

    return Keyset(
        trust_domain="perf",
        policy=SignaturePolicy(
            requirements=(SignatureRequirement(family=family, suites=frozenset({signer.suite})),)  # type: ignore[arg-type]
        ),
        entries=(KeysetEntry(key=signer.verification_key, status="active", custody="software"),),
    )


@pytest.mark.perf
@pytest.mark.perf_gate
@pytest.mark.parametrize("suite", _SUITES)
async def test_local_sign_benchmark(
    async_benchmark: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str
) -> None:
    """One local signature over a framed 1 KiB message."""

    signer = _signer(tmp_path, monkeypatch, suite)
    message = signed_message(_DOMAIN, _PAYLOAD)

    await async_benchmark(signer.sign, message)


@pytest.mark.perf
@pytest.mark.perf_gate
@pytest.mark.parametrize("suite", _SUITES)
async def test_pyca_verify_benchmark(
    async_benchmark: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str
) -> None:
    """One native verification, the public key loaded from raw bytes each time."""

    signer = _signer(tmp_path, monkeypatch, suite)
    message = signed_message(_DOMAIN, _PAYLOAD)
    signature = await signer.sign(message)
    verifier = PyCaVerifier()

    async def run() -> None:
        await verifier.verify(message, signature, key=signer.verification_key)

    await async_benchmark(run)


@pytest.mark.perf
@pytest.mark.perf_gate
@pytest.mark.parametrize("suite", _SUITES)
async def test_signature_set_verify_benchmark(
    async_benchmark: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str
) -> None:
    """A one-signature set checked against its keyset and policy."""

    signer = _signer(tmp_path, monkeypatch, suite)
    keyset = _keyset(signer)
    signatures = [await signer.sign(signed_message(_DOMAIN, _PAYLOAD))]
    verifier = SignatureVerifier(keyset=keyset)

    async def run() -> None:
        await verifier.verify(domain=_DOMAIN, payload=_PAYLOAD, signatures=signatures)

    await async_benchmark(run)
