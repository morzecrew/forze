"""Tests for the core :class:`CryptoDepsModule` wiring."""

from __future__ import annotations

from typing import Any

import pytest

from forze.application.contracts.crypto import (
    AeadDepKey,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPurpose,
    KeyDirectoryDepKey,
    KeyManagementDepKey,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
)
from forze.application.execution import CryptoDepsModule
from forze.application.integrations.crypto import Keyring
from forze_mock import MockKeyManagement
from tests.support.execution_context import context_from_modules

# ----------------------- #


def _module() -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )


# ....................... #


def test_registers_full_crypto_stack() -> None:
    ctx = context_from_modules(_module())

    assert isinstance(ctx.deps.provide(KeyManagementDepKey), MockKeyManagement)
    assert isinstance(ctx.deps.provide(AeadDepKey), AesGcmAead)
    assert isinstance(ctx.deps.provide(KeyDirectoryDepKey), StaticKeyDirectory)
    assert isinstance(ctx.deps.provide(KeyringDepKey), Keyring)


# ....................... #


async def test_resolved_keyring_round_trips() -> None:
    ctx = context_from_modules(_module())
    keyring = ctx.deps.provide(KeyringDepKey)

    blob = await keyring.encrypt(b"secret", tenant=None)

    assert await keyring.decrypt(blob) == b"secret"


# ....................... #


def test_keyring_cache_and_ttl_knobs_are_forwarded() -> None:
    module = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        max_dek_messages=7,
        dek_ttl_seconds=30.0,
        decrypt_cache_max=16,
        enc_cache_max=8,
        max_chunk_size=128 << 20,
    )
    keyring = context_from_modules(module).deps.provide(KeyringDepKey)

    assert keyring.max_dek_messages == 7
    assert keyring.dek_ttl_seconds == 30.0
    assert keyring.decrypt_cache_max == 16
    assert keyring.enc_cache_max == 8
    assert keyring.max_chunk_size == 128 << 20


def test_keyring_defaults_match_when_knobs_unset() -> None:
    keyring = context_from_modules(_module()).deps.provide(KeyringDepKey)

    # Unset knobs keep the keyring's own defaults — behavior is unchanged.
    assert keyring.dek_ttl_seconds is None
    assert keyring.decrypt_cache_max == 1024
    assert keyring.enc_cache_max == 1024
    assert keyring.max_chunk_size == 64 << 20


# ....................... #


class _UncataloguedAead:
    """An application's own AEAD, whose label the catalogue does not know."""

    algorithm = "AES-256-GCM-SIV"

    def seal(self, *, key: bytes, plaintext: bytes, aad: bytes = b"") -> tuple[bytes, bytes]:
        raise AssertionError("not called")

    def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        raise AssertionError("not called")


@pytest.mark.parametrize(
    ("aead", "suites"),
    [
        (ChaCha20Poly1305Aead(), ("fzev1/chacha20-poly1305", "fzec1/chacha20-poly1305")),
        (_UncataloguedAead(), (None, None)),
    ],
    ids=["chacha", "uncatalogued"],
)
def test_the_keyring_records_name_the_aead_s_suite(aead: Any, suites: tuple[Any, ...]) -> None:
    module = CryptoDepsModule(
        kms=MockKeyManagement(), directory=StaticKeyDirectory(KeyRef(key_id="cmk")), aead=aead
    )
    records = {r.component: r for r in module.crypto_evidence()}

    assert (
        records["crypto.keyring/fzev1"].configured_suite,
        records["crypto.keyring/fzec1"].configured_suite,
    ) == suites
    assert records["crypto.keyring/fzev1"].purpose is CryptoPurpose.AEAD_STORAGE
    # A backend that reports itself gets no presence record from the module.
    assert "crypto.kms" not in records
