"""What a :class:`Keyring` reports as crypto evidence: its own records, then its backend's."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from forze.application.contracts.crypto import (
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoEvidence,
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    DataKey,
    KeyRef,
    StaticKeyDirectory,
    assess,
)
from forze.application.integrations.crypto import Keyring
from forze_kms.local import LocalKeyManagement

# ----------------------- #


class _UncataloguedAead:
    """An application's own AEAD, whose label the catalogue does not know."""

    algorithm = "AES-256-GCM-SIV"

    def seal(self, *, key: bytes, plaintext: bytes, aad: bytes = b"") -> tuple[bytes, bytes]:
        raise AssertionError("not called")

    def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        raise AssertionError("not called")


class _SilentBackend:
    """A key backend of the application's own, which reports nothing about itself."""

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        raise AssertionError("not called")

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        raise AssertionError("not called")


class _CallableField(_SilentBackend):
    """A backend whose ``crypto_evidence`` is a field holding a callable, not a method."""

    def __init__(self) -> None:
        self.crypto_evidence = lambda: ()


class _ReportsNoRecord(_SilentBackend):
    """A backend whose ``crypto_evidence`` is a method that returns no record."""

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return ()


class _OnlySigns(_SilentBackend):
    """A backend that reports a signing key and nothing about key wrapping."""

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return (
            CryptoEvidence(
                component="crypto.kms/sign",
                purpose=CryptoPurpose.SIGNATURE,
                implementation="app",
                parameters={"key": 64},
            ),
        )


class _AlsoSigns(_SilentBackend):
    """A backend that reports a signing key beside its key wrapping, each with a size."""

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return (
            CryptoEvidence(
                component="crypto.kms",
                purpose=CryptoPurpose.KEY_WRAP,
                implementation="app",
                parameters={"key": 32},
            ),
            CryptoEvidence(
                component="crypto.kms/sign",
                purpose=CryptoPurpose.SIGNATURE,
                implementation="app",
                parameters={"key": 64},
            ),
        )


def _keyring(kms: Any = None, aead: Any = None) -> Keyring:
    return Keyring(
        kms=kms if kms is not None else LocalKeyManagement(keys={"cmk": b"k" * 32}),
        aead=aead if aead is not None else AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )


# ....................... #


@pytest.mark.parametrize(
    ("aead", "suites"),
    [
        (ChaCha20Poly1305Aead(), ("fzev1/chacha20-poly1305", "fzec1/chacha20-poly1305")),
        (_UncataloguedAead(), (None, None)),
    ],
    ids=["chacha", "uncatalogued"],
)
def test_the_records_name_the_aead_s_suite(aead: Any, suites: tuple[Any, ...]) -> None:
    records = {r.component: r for r in _keyring(aead=aead).crypto_evidence()}

    assert (
        records["crypto.keyring/fzev1"].configured_suite,
        records["crypto.keyring/fzec1"].configured_suite,
    ) == suites
    assert records["crypto.keyring/fzev1"].purpose is CryptoPurpose.AEAD_STORAGE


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
    storage = CryptoRequirement(id="storage", purpose=CryptoPurpose.AEAD_STORAGE)
    findings = assess(
        CryptoPolicy(name="app/1", requirements=(storage,)),
        _keyring(aead=aead).crypto_evidence(),
        now=datetime(2027, 3, 1, tzinfo=UTC),
    ).findings

    assert {(f.component, f.status, f.reason) for f in findings} == {
        ("crypto.keyring/fzev1", *outcome),
        ("crypto.keyring/fzec1", *outcome),
    }


def test_the_backend_s_records_follow_the_keyring_s_own() -> None:
    records = _keyring().crypto_evidence()

    assert [(r.component, r.purpose) for r in records] == [
        ("crypto.keyring/fzev1", CryptoPurpose.AEAD_STORAGE),
        ("crypto.keyring/fzec1", CryptoPurpose.AEAD_STORAGE),
        ("crypto.kms.local", CryptoPurpose.KEY_WRAP),
    ]
    assert records[-1].configured_suite == "kms/local-v2"
    # The data-key size is the one the backend reports.
    assert dict(records[0].parameters) == {"key": 32}


@pytest.mark.parametrize(
    "backend",
    [_SilentBackend, _CallableField, _ReportsNoRecord],
    ids=["silent", "field", "no-record"],
)
def test_a_backend_that_reports_nothing_is_reported_present_and_unobservable(
    backend: type[_SilentBackend],
) -> None:
    *own, presence = _keyring(backend()).crypto_evidence()

    assert (presence.component, presence.purpose, presence.implementation) == (
        f"crypto.kms.{backend.__name__}",
        CryptoPurpose.KEY_WRAP,
        backend.__qualname__,
    )
    assert presence.limitations == frozenset({"unobservable"})
    assert (presence.custody, presence.configured_suite, dict(presence.parameters)) == (
        None,
        None,
        {},
    )
    # No data-key size is known, so the keyring's records carry none.
    assert [dict(r.parameters) for r in own] == [{}, {}]


def test_data_key_sizes_come_from_the_backend_s_key_wrap_records_only() -> None:
    records = _keyring(_AlsoSigns()).crypto_evidence()

    assert [
        (r.component, dict(r.parameters))
        for r in records
        if r.purpose is CryptoPurpose.AEAD_STORAGE
    ] == [("crypto.keyring/fzev1", {"key": 32}), ("crypto.keyring/fzec1", {"key": 32})]


def test_a_backend_reporting_no_key_wrap_record_is_reported_present_beside_its_records() -> None:
    *own, signing, presence = _keyring(_OnlySigns()).crypto_evidence()

    assert (signing.component, signing.purpose) == ("crypto.kms/sign", CryptoPurpose.SIGNATURE)
    assert (presence.component, presence.purpose, presence.limitations) == (
        "crypto.kms._OnlySigns",
        CryptoPurpose.KEY_WRAP,
        frozenset({"unobservable"}),
    )
    # A size of another purpose is no data-key size.
    assert [dict(r.parameters) for r in own] == [{}, {}]


class _TextPurpose(_SilentBackend):
    """A backend that names its record's purpose as plain text."""

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        return (
            CryptoEvidence(
                component="crypto.kms",
                purpose="key_wrap",  # type: ignore[arg-type]
                implementation="app",
                parameters={"key": 16},
            ),
        )


def test_a_key_wrap_purpose_given_as_text_carries_its_data_key_size() -> None:
    records = _keyring(_TextPurpose()).crypto_evidence()

    assert [dict(r.parameters) for r in records if r.purpose == CryptoPurpose.AEAD_STORAGE] == [
        {"key": 16},
        {"key": 16},
    ]
    # The text record counts as key wrapping, so no presence record is added.
    assert [r.component for r in records].count("crypto.kms") == 1
