"""Tests for the suite catalogue and its lookups."""

from __future__ import annotations

import re
from typing import Any

import pytest

from forze.base.crypto import (
    REVIEW_REQUIRED,
    SUITE_CATALOGUE,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoProperty,
    CryptoPurpose,
    SuiteDescriptor,
    SuiteId,
    suite,
    suite_by_code,
    v1_suite,
)
from forze.base.crypto.mldsa import _SIZES as _MLDSA_SIZES  # pyright: ignore[reportPrivateUsage]
from forze.base.exceptions import CoreException, ExceptionKind

pytestmark = pytest.mark.unit

# ----------------------- #

_AEAD = {"key": 32, "nonce": 12, "tag": 16}


def _tls(code: int, name: str, *properties: str) -> dict[str, Any]:
    return {
        "code": code,
        "id": name,
        "purpose": "transport",
        "primitive": name,
        "encoding": "tls13-group",
        "framing": "handshake",
        "transcript": "handshake",
        "key_role": "peer",
        "reader_generation": 1,
        "parameters": {},
        "limits": {},
        "properties": set(properties),
        "leakage": set(),
    }


def _v1(code: int, encoding: str, framing: str, primitive: str, transcript: str) -> dict[str, Any]:
    return {
        "code": code,
        "id": f"{encoding}/{primitive}",
        "purpose": "aead_storage",
        "primitive": primitive,
        "encoding": encoding,
        "framing": framing,
        "transcript": transcript,
        "key_role": "data_key",
        "reader_generation": 1,
        "parameters": _AEAD,
        "limits": {},
        "properties": {"key_256"},
        "leakage": {"length"},
    }


# Every released catalogue, in full. A released entry never changes and its code is never
# given to another suite: append a new snapshot when a release adds suites, never edit one.
_RELEASED: tuple[tuple[dict[str, Any], ...], ...] = (
    (
        _v1(1, "fzev1", "whole", "aes-256-gcm", "caller-aad"),
        _v1(2, "fzev1", "whole", "chacha20-poly1305", "caller-aad"),
        _v1(3, "fzec1", "chunked", "aes-256-gcm", "caller-aad+chunk-index+final"),
        _v1(4, "fzec1", "chunked", "chacha20-poly1305", "caller-aad+chunk-index+final"),
        {
            "code": 5,
            "id": "fzsiv1/aes-256-siv",
            "purpose": "deterministic",
            "primitive": "aes-256-siv",
            "encoding": "fzsiv1",
            "framing": "field",
            "transcript": "none",
            "key_role": "root_secret",
            "reader_generation": 1,
            "parameters": {"key": 64, "kdf": "hkdf-sha256"},
            "limits": {},
            "properties": {"key_256", "nonce_misuse_resistant"},
            "leakage": {"equality", "length"},
        },
        {
            "code": 6,
            "id": "kms/local-v2",
            "purpose": "key_wrap",
            "primitive": "aes-256-gcm",
            "encoding": "kms-local-v2",
            "framing": "whole",
            "transcript": "key-ref",
            "key_role": "wrapping_key",
            "reader_generation": 1,
            "parameters": {"master": 32, "salt": 32, "nonce": 12},
            "limits": {},
            "properties": {"key_256"},
            "leakage": set(),
        },
        _tls(7, "x25519"),
        _tls(8, "secp256r1"),
        _tls(9, "secp384r1"),
        _tls(10, "x25519mlkem768", "pq_kem"),
        _tls(11, "secp256r1mlkem768", "pq_kem"),
        _tls(12, "secp384r1mlkem1024", "pq_kem"),
    ),
)


def _fzsig1(
    code: int, primitive: str, public_key: int, signature: int, *extra: str
) -> dict[str, Any]:
    return {
        "code": code,
        "id": f"fzsig1/{primitive}",
        "purpose": "signature",
        "primitive": primitive,
        "encoding": "fzsig1",
        "framing": "detached",
        "transcript": "domain+payload",
        "key_role": "signing_keypair",
        "reader_generation": 1,
        "parameters": {"public_key": public_key, "signature": signature, "seed": 32, "context": 0},
        "limits": {},
        "properties": {"publicly_verifiable", *extra},
        "leakage": set(),
    }


_RELEASED = (
    *_RELEASED,
    (
        *_RELEASED[-1],
        _fzsig1(13, "ml-dsa-65", 1952, 3309, "pq_signature"),
        _fzsig1(14, "ml-dsa-87", 2592, 4627, "pq_signature", "nist_category_5"),
        _fzsig1(15, "ed25519", 32, 64),
    ),
)

_ML_DSA = {"ml-dsa-44": (1312, 2420), "ml-dsa-65": (1952, 3309), "ml-dsa-87": (2592, 4627)}


def _token(code: int, encoding: str, name: str, primitive: str, *extra: str) -> dict[str, Any]:
    jws = encoding == "jws-compact"
    sizes = _ML_DSA.get(primitive)

    return {
        "code": code,
        "id": f"{'jws' if jws else 'cose'}/{name}",
        "purpose": "signature",
        "primitive": primitive,
        "encoding": encoding,
        "framing": "compact" if jws else "assertion",
        "transcript": "header+payload" if jws else "authenticator-data+client-data-hash",
        "key_role": "signing_keypair",
        "reader_generation": 1,
        "parameters": (
            {} if sizes is None else {"public_key": sizes[0], "signature": sizes[1], "context": 0}
        ),
        "limits": {},
        "properties": {"publicly_verifiable", *extra},
        "leakage": set(),
    }


_PQ = "pq_signature"
_CAT5 = "nist_category_5"

_RELEASED = (
    *_RELEASED,
    (
        *_RELEASED[-1],
        {
            "code": 16,
            "id": "jws/hs256",
            "purpose": "mac",
            "primitive": "hmac-sha256",
            "encoding": "jws-compact",
            "framing": "compact",
            "transcript": "header+payload",
            "key_role": "mac_key",
            "reader_generation": 1,
            "parameters": {},
            "limits": {},
            "properties": set(),
            "leakage": set(),
        },
        _token(17, "jws-compact", "rs256", "rsa-pkcs1v15-sha256"),
        _token(18, "jws-compact", "rs384", "rsa-pkcs1v15-sha384"),
        _token(19, "jws-compact", "rs512", "rsa-pkcs1v15-sha512"),
        _token(20, "jws-compact", "es256", "ecdsa-p256-sha256"),
        _token(21, "jws-compact", "es384", "ecdsa-p384-sha384"),
        _token(22, "jws-compact", "es512", "ecdsa-p521-sha512"),
        _token(23, "jws-compact", "eddsa", "eddsa"),
        _token(24, "jws-compact", "ml-dsa-44", "ml-dsa-44", _PQ),
        _token(25, "jws-compact", "ml-dsa-65", "ml-dsa-65", _PQ),
        _token(26, "jws-compact", "ml-dsa-87", "ml-dsa-87", _PQ, _CAT5),
        _token(27, "cose", "es256", "ecdsa-p256-sha256"),
        _token(28, "cose", "eddsa", "eddsa"),
        _token(29, "cose", "es384", "ecdsa-p384-sha384"),
        _token(30, "cose", "es512", "ecdsa-p521-sha512"),
        _token(31, "cose", "ps256", "rsa-pss-sha256"),
        _token(32, "cose", "rs256", "rsa-pkcs1v15-sha256"),
        _token(33, "cose", "es256k", "ecdsa-secp256k1-sha256"),
        _token(34, "cose", "ml-dsa-44", "ml-dsa-44", _PQ),
        _token(35, "cose", "ml-dsa-65", "ml-dsa-65", _PQ),
        _token(36, "cose", "ml-dsa-87", "ml-dsa-87", _PQ, _CAT5),
    ),
)

_V2_LIMITS = {
    "whole": {
        "max_header": 2048,
        "key_ns": 128,
        "key_id": 512,
        "key_version": 64,
        "wrapped_dek": 1024,
        "max_payload": 16 << 20,
    },
    "chunked": {
        "max_header": 2048,
        "key_ns": 128,
        "key_id": 512,
        "key_version": 64,
        "wrapped_dek": 1024,
        "max_chunk_size": 64 << 20,
        "max_frames": 81920,
    },
}


def _v2(code: int, encoding: str, framing: str, primitive: str) -> dict[str, Any]:
    return {
        "code": code,
        "id": f"{encoding}/{primitive}",
        "purpose": "aead_storage",
        "primitive": primitive,
        "encoding": encoding,
        "framing": framing,
        "transcript": "header+aad" if framing == "whole" else "header+aad+chunk-index+final",
        "key_role": "data_key",
        "reader_generation": 2,
        "parameters": _AEAD,
        "limits": _V2_LIMITS[framing],
        "properties": {"key_256", "header_authenticated"},
        "leakage": {"length"},
    }


_RELEASED = (
    *_RELEASED,
    (
        *_RELEASED[-1],
        _v2(37, "fzev2", "whole", "aes-256-gcm"),
        _v2(38, "fzev2", "whole", "chacha20-poly1305"),
        _v2(39, "fzec2", "chunked", "aes-256-gcm"),
        _v2(40, "fzec2", "chunked", "chacha20-poly1305"),
    ),
)

_SUITE_ID = re.compile(r"[a-z0-9][a-z0-9.-]*(/[a-z0-9][a-z0-9.-]*)?")


def _render(descriptor: SuiteDescriptor) -> dict[str, Any]:
    return {
        "code": descriptor.code,
        "id": str(descriptor.id),
        "purpose": str(descriptor.purpose),
        "primitive": descriptor.primitive,
        "encoding": descriptor.encoding,
        "framing": descriptor.framing,
        "transcript": descriptor.transcript,
        "key_role": descriptor.key_role,
        "reader_generation": descriptor.reader_generation,
        "parameters": dict(descriptor.parameters),
        "limits": dict(descriptor.limits),
        "properties": {str(p) for p in descriptor.properties},
        "leakage": set(descriptor.leakage),
    }


def _assert_unknown_suite(error: pytest.ExceptionInfo[CoreException], probe: str) -> None:
    assert error.value.kind is ExceptionKind.VALIDATION
    assert error.value.code == "core.crypto.unknown_suite"
    assert error.value.details is None

    if probe.strip():
        assert probe.strip() not in str(error.value)


# ----------------------- #


class TestCatalogue:
    @pytest.mark.parametrize("snapshot", _RELEASED)
    def test_every_released_entry_is_unchanged_under_its_code(
        self, snapshot: tuple[dict[str, Any], ...]
    ) -> None:
        by_code = {d.code: d for d in SUITE_CATALOGUE.values()}

        for entry in snapshot:
            assert entry["code"] in by_code, f"released code {entry['code']} removed"
            assert _render(by_code[entry["code"]]) == entry

    def test_codes_are_unique_and_zero_is_reserved(self) -> None:
        codes = [d.code for d in SUITE_CATALOGUE.values()]

        assert len(codes) == len(set(codes))
        assert 0 not in codes
        assert all(0 < code <= 0xFFFF for code in codes)

    def test_the_live_catalogue_is_the_latest_snapshot(self) -> None:
        # A suite added without a snapshot would ship with no record that pins its code.
        assert sorted(map(_render, SUITE_CATALOGUE.values()), key=lambda e: e["code"]) == list(
            _RELEASED[-1]
        )

    def test_every_ml_dsa_entry_carries_the_primitive_s_lengths(self) -> None:
        entries = [d for d in SUITE_CATALOGUE.values() if d.primitive in _MLDSA_SIZES]

        assert len(entries) == 8

        for descriptor in entries:
            parameters = descriptor.parameters

            assert (parameters["public_key"], parameters["signature"]) == _MLDSA_SIZES[
                descriptor.primitive
            ]

    def test_ids_follow_the_grammar_and_key_the_catalogue(self) -> None:
        for suite_id, descriptor in SUITE_CATALOGUE.items():
            assert suite_id == descriptor.id
            assert len(suite_id) <= 64
            assert _SUITE_ID.fullmatch(suite_id)

    def test_review_required_names_only_catalogued_suites(self) -> None:
        assert SUITE_CATALOGUE.keys() >= REVIEW_REQUIRED

    def test_the_catalogue_cannot_be_edited(self) -> None:
        with pytest.raises(TypeError):
            SUITE_CATALOGUE[SuiteId("x448")] = SUITE_CATALOGUE[SuiteId("x25519")]  # type: ignore[index]

    def test_a_descriptor_keeps_a_private_copy_of_its_mappings(self) -> None:
        parameters: dict[str, int | str] = {"key": 32}
        descriptor = SuiteDescriptor(
            id=SuiteId("t/x"),
            code=99,
            purpose=CryptoPurpose.MAC,
            primitive="x",
            encoding="t",
            framing="whole",
            transcript="none",
            key_role="mac_key",
            reader_generation=1,
            parameters=parameters,
        )
        parameters["key"] = 16

        assert descriptor.parameters["key"] == 32

        with pytest.raises(TypeError):
            descriptor.parameters["key"] = 16  # type: ignore[index]

    def test_hybrid_groups_alone_carry_pq_kem(self) -> None:
        transport = {
            d.id: CryptoProperty.PQ_KEM in d.properties
            for d in SUITE_CATALOGUE.values()
            if d.purpose is CryptoPurpose.TRANSPORT
        }

        assert transport == {
            "x25519": False,
            "secp256r1": False,
            "secp384r1": False,
            "x25519mlkem768": True,
            "secp256r1mlkem768": True,
            "secp384r1mlkem1024": True,
        }


# ....................... #


class TestSuite:
    def test_every_catalogued_id_resolves(self) -> None:
        for suite_id, descriptor in SUITE_CATALOGUE.items():
            assert suite(suite_id) is descriptor

    @pytest.mark.parametrize(
        "probe",
        [
            "fzev1/aes-128-gcm",  # uncatalogued
            "x448",  # an uncatalogued TLS group
            "FZEV1/AES-256-GCM",  # uppercase is unknown, never lowered
            "X25519MLKEM768",
            "a" * 65,  # past the length limit
            "fzev1/aes-256-gcm" + "a" * 48,
            " fzev1/aes-256-gcm",  # never stripped
            "fzev1/aes-256-gcm\x00",
            "fzev1/аes-256-gcm",  # Cyrillic a
            "ｆzev1/aes-256-gcm",  # fullwidth f, which NFKC would fold
            "",
        ],
    )
    def test_anything_uncatalogued_is_refused_unechoed(self, probe: str) -> None:
        with pytest.raises(CoreException) as error:
            suite(probe)

        _assert_unknown_suite(error, probe)

    @pytest.mark.parametrize("probe", [b"fzev1/aes-256-gcm", 1, None, ["x25519"]])
    def test_a_value_of_another_type_is_refused(self, probe: object) -> None:
        with pytest.raises(CoreException) as error:
            suite(probe)  # type: ignore[arg-type]

        assert error.value.code == "core.crypto.unknown_suite"


# ....................... #


class TestSuiteByCode:
    def test_every_code_resolves_within_its_own_encoding(self) -> None:
        for descriptor in SUITE_CATALOGUE.values():
            assert suite_by_code(descriptor.code, encoding=descriptor.encoding) is descriptor

    @pytest.mark.parametrize(
        ("code", "encoding"),
        [
            (0, "fzev1"),  # reserved
            (13, "fzev1"),
            (-1, "fzev1"),
            (0x10000, "fzev1"),
            (1, "fzec1"),  # a v1 whole-value code inside a chunked header
            (3, "fzev1"),
            (7, "fzev1"),  # a TLS group inside an envelope header
            (1, "tls13-group"),
            (1, "FZEV1"),  # the encoding is compared exactly too
            (1, "fzev2"),
        ],
    )
    def test_an_uncatalogued_or_foreign_code_is_refused_unechoed(
        self, code: int, encoding: str
    ) -> None:
        with pytest.raises(CoreException) as error:
            suite_by_code(code, encoding=encoding)

        assert error.value.code == "core.crypto.unknown_suite"
        assert error.value.details is None
        assert encoding not in str(error.value)

    @pytest.mark.parametrize("code", [True, 1.0, "1"])
    def test_a_code_that_is_not_an_int_is_refused(self, code: object) -> None:
        with pytest.raises(CoreException) as error:
            suite_by_code(code, encoding="fzev1")  # type: ignore[arg-type]

        assert error.value.code == "core.crypto.unknown_suite"


# ....................... #


class TestV1Suite:
    def test_the_fixed_table_maps_each_shipped_aead_label(self) -> None:
        gcm, chacha = AesGcmAead().algorithm, ChaCha20Poly1305Aead().algorithm

        assert v1_suite(gcm, chunked=False).id == "fzev1/aes-256-gcm"
        assert v1_suite(chacha, chunked=False).id == "fzev1/chacha20-poly1305"
        assert v1_suite(gcm, chunked=True).id == "fzec1/aes-256-gcm"
        assert v1_suite(chacha, chunked=True).id == "fzec1/chacha20-poly1305"

    def test_no_v1_suite_authenticates_its_header(self) -> None:
        for chunked in (False, True):
            for label in ("AES-256-GCM", "ChaCha20-Poly1305"):
                assert (
                    CryptoProperty.HEADER_AUTHENTICATED
                    not in v1_suite(label, chunked=chunked).properties
                )

    @pytest.mark.parametrize(
        "label", ["aes-256-gcm", "AES-128-GCM", "AES-256-SIV", "custom-aead", "", "AES-256-GCM "]
    )
    def test_any_other_label_is_refused_unechoed(self, label: str) -> None:
        for chunked in (False, True):
            with pytest.raises(CoreException) as error:
                v1_suite(label, chunked=chunked)

            _assert_unknown_suite(error, label)
