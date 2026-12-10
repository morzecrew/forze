"""Round-trip and authentication tests for :class:`EnvelopeCipher`.

Exercises the provider-agnostic core through the in-memory mock backends, so the
full encrypt → pack → unpack → decrypt path runs with no infrastructure.
"""

from __future__ import annotations

import pytest

from forze.application.contracts.crypto import (
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPurpose,
    EnvelopeCipher,
    KeyRef,
    is_envelope,
)
from forze.application.contracts.crypto.cipher import (
    aead_storage_evidence,
    key_backend_evidence,
)
from forze.base.exceptions import CoreException, ExceptionKind
from forze_kms.local import LocalKeyManagement
from forze_mock import MockKeyManagement

# ----------------------- #


def _cipher() -> EnvelopeCipher:
    return EnvelopeCipher(kms=MockKeyManagement(), aead=AesGcmAead())


_KEY = KeyRef(key_id="tenant/42/cmk")


# ....................... #


async def test_encrypt_decrypt_round_trip() -> None:
    cipher = _cipher()
    plaintext = b"alice@example.com"

    blob = await cipher.encrypt(plaintext, key_ref=_KEY)
    restored = await cipher.decrypt(blob)

    assert restored == plaintext


# ....................... #


async def test_ciphertext_is_a_self_describing_envelope() -> None:
    blob = await _cipher().encrypt(b"secret", key_ref=_KEY)

    assert is_envelope(blob)
    assert b"secret" not in blob  # plaintext is not present verbatim


# ....................... #


async def test_encrypt_is_non_deterministic() -> None:
    cipher = _cipher()

    first = await cipher.encrypt(b"same", key_ref=_KEY)
    second = await cipher.encrypt(b"same", key_ref=_KEY)

    assert first != second  # fresh data key + nonce per call


# ....................... #


async def test_associated_data_round_trips() -> None:
    cipher = _cipher()
    aad = b"tenant=42|field=email"

    blob = await cipher.encrypt(b"pii", key_ref=_KEY, aad=aad)

    assert await cipher.decrypt(blob, aad=aad) == b"pii"


# ....................... #


async def test_decrypt_with_wrong_aad_fails_authentication() -> None:
    cipher = _cipher()
    blob = await cipher.encrypt(b"pii", key_ref=_KEY, aad=b"tenant=42")

    with pytest.raises(CoreException) as excinfo:
        await cipher.decrypt(blob, aad=b"tenant=99")

    assert excinfo.value.kind is ExceptionKind.VALIDATION


# ....................... #


async def test_decrypt_rejects_tampered_ciphertext() -> None:
    cipher = _cipher()
    blob = bytearray(await cipher.encrypt(b"pii", key_ref=_KEY))
    blob[-1] ^= 0xFF  # flip a ciphertext/tag byte

    with pytest.raises(CoreException) as excinfo:
        await cipher.decrypt(bytes(blob))

    assert excinfo.value.kind is ExceptionKind.VALIDATION


# ....................... #


async def test_decrypt_rejects_non_envelope() -> None:
    with pytest.raises(CoreException) as excinfo:
        await _cipher().decrypt(b"not an envelope")

    assert excinfo.value.kind is ExceptionKind.VALIDATION


# ....................... #


class _UncataloguedAead:
    """An application's own AEAD, whose label the catalogue does not know."""

    algorithm = "AES-256-GCM-SIV"

    def seal(self, *, key: bytes, plaintext: bytes, aad: bytes = b"") -> tuple[bytes, bytes]:
        raise AssertionError("not called")

    def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        raise AssertionError("not called")


def test_it_reports_its_own_aead_then_its_key_backend_s_evidence() -> None:
    own, backend = _cipher().crypto_evidence()

    assert (own.component, own.purpose, own.configured_suite, own.limitations) == (
        "crypto.envelope/fzev1",
        CryptoPurpose.AEAD_STORAGE,
        "fzev1/aes-256-gcm",
        frozenset(),
    )
    assert (backend.component, backend.purpose, backend.synthetic) == (
        "crypto.kms.mock",
        CryptoPurpose.KEY_WRAP,
        True,
    )


def test_its_aead_record_names_the_aead_s_suite() -> None:
    kms = LocalKeyManagement(keys={"cmk": b"k" * 32})
    own, _ = EnvelopeCipher(kms=kms, aead=ChaCha20Poly1305Aead()).crypto_evidence()

    assert (own.configured_suite, own.limitations, dict(own.parameters)) == (
        "fzev1/chacha20-poly1305",
        frozenset(),
        {"key": 32},
    )


def test_a_record_for_an_aead_outside_the_catalogue_names_no_suite() -> None:
    # A reader refuses such an AEAD when it is built, so only a holder that reads no envelope,
    # such as an archive sealer, reports one.
    backend = key_backend_evidence(LocalKeyManagement(keys={"cmk": b"k" * 32}))
    (own,) = aead_storage_evidence("app.sealer", _UncataloguedAead(), backend, chunked=True)

    assert (own.configured_suite, own.limitations, dict(own.parameters)) == (
        None,
        frozenset({"unobservable"}),
        {"key": 32},
    )
