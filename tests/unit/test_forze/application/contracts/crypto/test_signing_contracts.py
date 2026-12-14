"""Tests for the signing contracts: keys, keysets, policies and the external mu."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from forze.application.contracts.crypto import CryptoPurpose, KeyIdentity
from forze.application.contracts.crypto.signing import (
    ExternalMu,
    Keyset,
    KeysetEntry,
    MuHasher,
    Signature,
    SignaturePolicy,
    SignatureRequirement,
    VerificationKey,
    mu_for,
)
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.exceptions import CoreException, ExceptionKind

pytestmark = pytest.mark.unit

# ----------------------- #

ML65 = "fzsig1/ml-dsa-65"
ML87 = "fzsig1/ml-dsa-87"
ED = "fzsig1/ed25519"
NOW = datetime(2026, 12, 8, tzinfo=UTC)


def _identity(
    key_id: str = "k",
    *,
    provider: str = "local",
    version: str | None = "v1",
    purpose: CryptoPurpose = CryptoPurpose.SIGNATURE,
    algorithm: str | None = None,
) -> KeyIdentity:
    return KeyIdentity(
        provider=provider,
        key_id=key_id,
        version=version,
        algorithm=algorithm,
        purpose=purpose,
        scope=None,
    )


def _public(suite: str, seed: int = 1) -> bytes:
    if suite == ED:
        return (
            ed25519.Ed25519PrivateKey.from_private_bytes(bytes([seed]) * 32)
            .public_key()
            .public_bytes_raw()
        )

    signing = MlDsaSigningKey.from_seed(suite.split("/")[1], bytes([seed]) * 32)  # type: ignore[arg-type]

    return signing.verifying_key().public_bytes()


def _key(suite: str, seed: int = 1, **identity: object) -> VerificationKey:
    return VerificationKey(
        key=_identity(f"k{seed}", **identity),  # type: ignore[arg-type]
        suite=suite,
        public_key=_public(suite, seed),
    )


def _entry(suite: str, seed: int = 1, **fields: object) -> KeysetEntry:
    return KeysetEntry(key=_key(suite, seed), status="active", custody="software", **fields)  # type: ignore[arg-type]


def _declaration(call: object) -> CoreException:
    with pytest.raises(CoreException) as refused:
        call()  # type: ignore[operator]

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "core.crypto.policy_declaration"

    return refused.value


def _ml_dsa(*suites: str) -> SignatureRequirement:
    return SignatureRequirement(family="ml-dsa", suites=frozenset(suites or (ML65,)))


# ....................... #


class TestSignature:
    def test_its_bytes_are_never_in_its_repr(self) -> None:
        signature = Signature(
            suite=ML65, provider="p", key_id="k", key_version="1", value=b"\xaa" * 8
        )

        assert "aaaa" not in repr(signature)

    def test_fields_are_type_checked(self) -> None:
        with pytest.raises(TypeError):
            Signature(suite=ML65, provider="p", key_id="k", key_version="1", value="abc")  # type: ignore[arg-type]


class TestVerificationKey:
    @pytest.mark.parametrize(
        "suite",
        [
            "fzev1/aes-256-gcm",
            "fzsig1/slh-dsa-sha2-128s",
            "FZSIG1/ML-DSA-65",
            "jws/ml-dsa-65",
            "cose/ml-dsa-65",
        ],
        ids=["symmetric", "uncatalogued", "not-normalized", "jws-token", "passkey"],
    )
    def test_a_suite_that_is_not_a_catalogued_signature_suite_is_refused(self, suite: str) -> None:
        _declaration(lambda: VerificationKey(key=_identity(), suite=suite, public_key=bytes(32)))

    def test_an_unknown_suite_is_refused_without_echoing_it(self) -> None:
        planted = "fzsig1/planted-canary"
        refused = _declaration(
            lambda: VerificationKey(key=_identity(), suite=planted, public_key=bytes(32))
        )

        assert refused.details is None
        assert planted not in str(refused) and planted not in repr(refused)

    @pytest.mark.parametrize(
        "identity",
        [
            _identity(purpose=CryptoPurpose.KEM),
            _identity(algorithm="ml-dsa-87"),
            _identity(version=None),
        ],
        ids=["kem-purpose", "another-algorithm", "no-version"],
    )
    def test_an_identity_that_cannot_name_the_key_is_refused(self, identity: KeyIdentity) -> None:
        _declaration(lambda: VerificationKey(key=identity, suite=ML65, public_key=_public(ML65)))

    @pytest.mark.parametrize(
        "public_key", [bytes(31), "x" * 32, bytearray(32)], ids=["short", "text", "bytearray"]
    )
    def test_a_public_key_of_the_wrong_length_or_type_is_refused(self, public_key: Any) -> None:
        with pytest.raises(CoreException) as refused:
            VerificationKey(key=_identity(), suite=ED, public_key=public_key)

        assert refused.value.kind is ExceptionKind.VALIDATION
        assert refused.value.code == "core.crypto.key_invalid"

    def test_an_spki_becomes_the_raw_key(self) -> None:
        public = ed25519.Ed25519PrivateKey.from_private_bytes(bytes(32)).public_key()
        spki = public.public_bytes(Encoding.DER, PublicFormat.SubjectPublicKeyInfo)

        key = VerificationKey.from_spki(spki, key=_identity(), suite=ED)

        assert key.public_key == public.public_bytes_raw()


class TestExternalMu:
    def test_it_has_no_public_constructor(self) -> None:
        with pytest.raises(TypeError):
            ExternalMu(value=bytes(64))  # type: ignore[call-arg]

        with pytest.raises(TypeError):
            ExternalMu()

    def test_mu_for_is_the_fips_204_computation_with_the_empty_context(self) -> None:
        key = _key(ML65)
        message = b"the message"

        tr = hashlib.shake_256(key.public_key).digest(64)
        expected = hashlib.shake_256(tr + b"\x00\x00" + message).digest(64)

        assert mu_for(key, message).value == expected

    def test_the_incremental_hasher_gives_the_same_mu(self) -> None:
        key = _key(ML87)
        hasher = MuHasher(key)
        hasher.update(b"the ")
        hasher.update(b"message")

        assert hasher.finalize().value == mu_for(key, b"the message").value

    def test_a_key_of_another_family_has_no_mu(self) -> None:
        with pytest.raises(CoreException) as refused:
            mu_for(_key(ED), b"message")

        assert refused.value.code == "core.crypto.pq_argument_invalid"

    def test_its_bytes_are_never_in_its_repr(self) -> None:
        mu = mu_for(_key(ML65), b"m")

        assert mu.value.hex() not in repr(mu)


class TestPolicy:
    def test_an_empty_policy_is_refused(self) -> None:
        _declaration(lambda: SignaturePolicy(requirements=()))

    def test_a_family_named_twice_is_refused(self) -> None:
        _declaration(lambda: SignaturePolicy(requirements=(_ml_dsa(ML65), _ml_dsa(ML87))))

    def test_a_suite_under_the_wrong_family_is_refused(self) -> None:
        _declaration(lambda: SignatureRequirement(family="ed25519", suites=frozenset({ML65})))

    @pytest.mark.parametrize(
        "suite", ["fzev1/aes-256-gcm", "kms/local-v2", "jws/ml-dsa-65", "cose/ml-dsa-87"]
    )
    def test_a_symmetric_suite_is_refused(self, suite: str) -> None:
        _declaration(lambda: SignatureRequirement(family="ml-dsa", suites=frozenset({suite})))

    def test_a_requirement_with_no_suite_or_an_unknown_family_is_refused(self) -> None:
        _declaration(lambda: SignatureRequirement(family="ml-dsa", suites=frozenset()))
        _declaration(lambda: SignatureRequirement(family="rsa", suites=frozenset({ML65})))  # type: ignore[arg-type]

    def test_one_family_may_allow_two_suites(self) -> None:
        policy = SignaturePolicy(requirements=(_ml_dsa(ML65, ML87),))

        assert policy.requirements[0].suites == {ML65, ML87}


class TestKeyset:
    def test_one_identity_twice_is_refused(self) -> None:
        first = _entry(ML65, 1)
        second = KeysetEntry(
            key=VerificationKey(key=first.key.key, suite=ED, public_key=_public(ED, 2)),
            status="active",
            custody="hsm",
        )

        _declaration(
            lambda: Keyset(
                trust_domain="t",
                policy=SignaturePolicy(requirements=(_ml_dsa(),)),
                entries=(first, second),
            )
        )

    def test_one_public_key_under_two_identities_is_refused(self) -> None:
        first = _entry(ML65, 1)
        second = KeysetEntry(
            key=VerificationKey(
                key=_identity("other"), suite=ML65, public_key=first.key.public_key
            ),
            status="active",
            custody="hsm",
        )

        _declaration(
            lambda: Keyset(
                trust_domain="t",
                policy=SignaturePolicy(requirements=(_ml_dsa(),)),
                entries=(first, second),
            )
        )

    def test_a_key_resolves_only_under_its_own_provider(self) -> None:
        entry = _entry(ML65, 1)
        keyset = Keyset(
            trust_domain="t", policy=SignaturePolicy(requirements=(_ml_dsa(),)), entries=(entry,)
        )

        assert keyset.find("local", "k1", "v1") is entry
        assert keyset.find("tenant-b", "k1", "v1") is None
        assert keyset.find("local", "k1", "v2") is None

    def test_a_static_keyset_is_epoch_zero_and_needs_a_trust_domain(self) -> None:
        policy = SignaturePolicy(requirements=(_ml_dsa(),))

        assert Keyset(trust_domain="t", policy=policy, entries=()).epoch == 0
        _declaration(lambda: Keyset(trust_domain="", policy=policy, entries=()))
        _declaration(lambda: Keyset(trust_domain="t", policy=policy, entries=(), epoch=-1))


class TestKeysetEntry:
    def test_bad_declarations_are_refused(self) -> None:
        key = _key(ED)

        _declaration(lambda: KeysetEntry(key=key, status="lost", custody="software"))  # type: ignore[arg-type]
        _declaration(lambda: KeysetEntry(key=key, status="active", custody=""))
        _declaration(
            lambda: KeysetEntry(
                key=key, status="active", custody="software", not_before=datetime(2026, 1, 1)
            )
        )
        _declaration(
            lambda: KeysetEntry(
                key=key, status="active", custody="software", not_before=NOW, not_after=NOW
            )
        )

    def test_issuance_needs_active_and_the_window(self) -> None:
        window = {"not_before": NOW, "not_after": NOW + timedelta(days=1)}

        assert _entry(ED, **window).issues_at(NOW)
        assert not _entry(ED, **window).issues_at(NOW - timedelta(seconds=1))
        assert not _entry(ED, **window).issues_at(NOW + timedelta(days=2))
        assert not KeysetEntry(key=_key(ED), status="verify_only", custody="s").issues_at(NOW)

    def test_verification_needs_not_revoked_and_past_not_before(self) -> None:
        assert _entry(ED, not_after=NOW).verifies_at(NOW + timedelta(days=9))
        assert not _entry(ED, not_before=NOW).verifies_at(NOW - timedelta(seconds=1))
        assert not KeysetEntry(key=_key(ED), status="revoked", custody="s").verifies_at(NOW)
        assert KeysetEntry(key=_key(ED), status="verify_only", custody="s").verifies_at(NOW)
