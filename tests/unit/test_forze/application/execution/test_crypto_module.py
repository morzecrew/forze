"""Tests for the core :class:`CryptoDepsModule` wiring."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from forze.application.contracts.crypto import (
    AeadDepKey,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    KeyDirectoryDepKey,
    KeyManagementDepKey,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
    assess,
)
from forze.application.execution import CryptoDepsModule
from forze.application.integrations.crypto import Keyring
from forze_kms.local import LocalKeyManagement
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


@pytest.mark.parametrize(
    ("aead", "outcome"),
    [
        (ChaCha20Poly1305Aead(), ("pass", "satisfied")),
        (_UncataloguedAead(), ("unknown", "unobservable")),
    ],
    ids=["chacha", "uncatalogued"],
)
def test_an_aead_outside_the_catalogue_is_unknown_under_any_storage_requirement(
    aead: Any, outcome: tuple[str, str]
) -> None:
    module = CryptoDepsModule(
        kms=LocalKeyManagement(keys={"cmk": b"k" * 32}),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        aead=aead,
    )
    storage = CryptoRequirement(id="storage", purpose=CryptoPurpose.AEAD_STORAGE)
    findings = assess(
        CryptoPolicy(name="app/1", requirements=(storage,)),
        module.crypto_evidence(),
        now=datetime(2027, 3, 1, tzinfo=UTC),
    ).findings

    assert {(f.component, f.status, f.reason) for f in findings} == {
        ("crypto.keyring/fzev1", *outcome),
        ("crypto.keyring/fzec1", *outcome),
    }
