"""Tests for the signed-message framing, local key ids and SPKI public keys."""

from __future__ import annotations

import hashlib

import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from forze.base.crypto import SUITE_CATALOGUE, CryptoPurpose, SuiteId
from forze.base.crypto.mldsa import _SIZES, MlDsaSigningKey  # pyright: ignore[reportPrivateUsage]
from forze.base.crypto.signatures import local_key_id, public_key_from_spki, signed_message
from forze.base.exceptions import CoreException, ExceptionKind

pytestmark = pytest.mark.unit

# ----------------------- #

_SIGNATURE_SUITES = sorted(
    suite
    for suite, d in SUITE_CATALOGUE.items()
    if d.purpose is CryptoPurpose.SIGNATURE and d.encoding == "fzsig1"
)


class TestSignedMessage:
    def test_the_frame_is_magic_version_length_domain_payload(self) -> None:
        assert signed_message("forze.audit.checkpoint/v1", b"\x00body") == (
            b"FZSG\x01\x19forze.audit.checkpoint/v1\x00body"
        )

    def test_two_domains_never_frame_one_payload_alike(self) -> None:
        assert signed_message("a/v1", b"x") != signed_message("a/v2", b"x")
        # The length byte keeps a domain from absorbing the payload's first bytes.
        assert signed_message("ab", b"c") != signed_message("a", b"bc")

    def test_an_empty_payload_frames_the_prefix(self) -> None:
        assert signed_message("d/v1", b"") + b"payload" == signed_message("d/v1", b"payload")

    @pytest.mark.parametrize("domain", ["", "x" * 256, "дом/v1"])
    def test_a_bad_domain_is_refused(self, domain: str) -> None:
        with pytest.raises(CoreException) as refused:
            signed_message(domain, b"payload")

        assert refused.value.kind is ExceptionKind.CONFIGURATION
        assert refused.value.code == "core.crypto.signature_domain_invalid"

    def test_the_longest_domain_frames(self) -> None:
        assert signed_message("x" * 255, b"")[5] == 255


class TestSuiteSizes:
    def test_the_signature_suites_are_the_three_this_release_signs(self) -> None:
        assert _SIGNATURE_SUITES == ["fzsig1/ed25519", "fzsig1/ml-dsa-65", "fzsig1/ml-dsa-87"]

    @pytest.mark.parametrize("parameter_set", ["ml-dsa-65", "ml-dsa-87"])
    def test_the_catalogue_sizes_equal_the_ml_dsa_table(self, parameter_set: str) -> None:
        parameters = SUITE_CATALOGUE[SuiteId(f"fzsig1/{parameter_set}")].parameters

        assert (parameters["public_key"], parameters["signature"]) == _SIZES[parameter_set]
        assert parameters["context"] == 0


class TestLocalKeyId:
    def test_it_is_the_full_sha256_of_suite_zero_and_key(self) -> None:
        public = bytes(range(32))

        assert local_key_id("fzsig1/ed25519", public) == (
            hashlib.sha256(b"fzsig1/ed25519\x00" + public).hexdigest()
        )
        assert len(local_key_id("fzsig1/ed25519", public)) == 64

    def test_one_key_under_another_suite_has_another_id(self) -> None:
        public = bytes(32)

        assert local_key_id("fzsig1/ed25519", public) != local_key_id("fzsig1/ml-dsa-65", public)


class TestSpki:
    def test_an_ml_dsa_spki_gives_the_raw_key(self) -> None:
        verifying = MlDsaSigningKey.from_seed("ml-dsa-87", bytes(32)).verifying_key()
        spki = verifying._key.public_bytes(  # pyright: ignore[reportPrivateUsage]
            Encoding.DER, PublicFormat.SubjectPublicKeyInfo
        )

        suite = SUITE_CATALOGUE[SuiteId("fzsig1/ml-dsa-87")]
        assert public_key_from_spki(suite, spki) == verifying.public_bytes()

    def test_an_ed25519_spki_gives_the_raw_key(self) -> None:
        key = ed25519.Ed25519PrivateKey.from_private_bytes(bytes(32)).public_key()
        spki = key.public_bytes(Encoding.DER, PublicFormat.SubjectPublicKeyInfo)

        suite = SUITE_CATALOGUE[SuiteId("fzsig1/ed25519")]
        assert public_key_from_spki(suite, spki) == key.public_bytes_raw()

    def test_a_key_of_another_suite_is_refused(self) -> None:
        key = ed25519.Ed25519PrivateKey.from_private_bytes(bytes(32)).public_key()
        spki = key.public_bytes(Encoding.DER, PublicFormat.SubjectPublicKeyInfo)

        with pytest.raises(CoreException) as refused:
            public_key_from_spki(SUITE_CATALOGUE[SuiteId("fzsig1/ml-dsa-65")], spki)

        assert refused.value.code == "core.crypto.key_invalid"

    @pytest.mark.parametrize(
        ("suite", "spki"),
        [
            ("fzsig1/ed25519", b"\x30\x03\x02\x01\x00"),
            ("fzsig1/ed25519", b"\x30" * 200),
            ("fzev1/aes-256-gcm", b"\x30"),
        ],
        ids=["not-an-spki", "oversized", "not-a-signature-suite"],
    )
    def test_anything_else_is_refused(self, suite: str, spki: bytes) -> None:
        with pytest.raises(CoreException) as refused:
            public_key_from_spki(SUITE_CATALOGUE[SuiteId(suite)], spki)

        assert refused.value.kind is ExceptionKind.VALIDATION
        assert refused.value.code == "core.crypto.key_invalid"
