"""The TOTP algorithm and the recovery-code service, against their standards and their rules."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

import pytest

from forze.base.exceptions import CoreException
from forze_identity.authn.domain.models.factors import TotpAlgorithm
from forze_identity.authn.services import ChallengeTokenConfig, RecoveryCodeService, TotpConfig
from forze_identity.authn.services import totp as totp_module
from forze_identity.authn.services.totp import (
    b32_secret,
    generate_totp_secret,
    hotp,
    match_step,
    normalize_totp_code,
    otpauth_uri,
    totp_step,
)

pytestmark = pytest.mark.unit

# ----------------------- #

# RFC 6238 Appendix B: one seed per hash, as long as its output.
_SEEDS: dict[TotpAlgorithm, bytes] = {
    "SHA1": b"1234567890" * 2,
    "SHA256": b"1234567890" * 3 + b"12",
    "SHA512": b"1234567890" * 6 + b"1234",
}

_VECTORS: list[tuple[int, str, str, str]] = [
    # unix time, SHA1, SHA256, SHA512 (8 digits, 30 s steps)
    (59, "94287082", "46119246", "90693936"),
    (1111111109, "07081804", "68084774", "25091201"),
    (1111111111, "14050471", "67062674", "99943326"),
    (1234567890, "89005924", "91819424", "93441116"),
    (2000000000, "69279037", "90698825", "38618901"),
    (20000000000, "65353130", "77737706", "47863826"),
]


@pytest.mark.parametrize(("unix", "sha1", "sha256", "sha512"), _VECTORS)
def test_rfc_6238_appendix_b_vectors(unix: int, sha1: str, sha256: str, sha512: str) -> None:
    step = totp_step(datetime.fromtimestamp(unix, tz=UTC))

    for algorithm, expected in (("SHA1", sha1), ("SHA256", sha256), ("SHA512", sha512)):
        assert hotp(_SEEDS[algorithm], step, digits=8, algorithm=algorithm) == expected  # type: ignore[arg-type]


def test_rfc_4226_appendix_d_six_digit_values() -> None:
    # The HOTP table pins the 6-digit truncation the TOTP default uses.
    expected = ["755224", "287082", "359152", "969429", "338314"]

    assert [hotp(_SEEDS["SHA1"], c, digits=6, algorithm="SHA1") for c in range(5)] == expected


class TestTheWindow:
    _KEY = _SEEDS["SHA1"]

    def _code(self, step: int) -> str:
        return hotp(self._KEY, step, digits=6, algorithm="SHA1")

    def test_the_window_stops_at_the_epoch(self) -> None:
        # A counter below 0 has no HOTP value; the first step still matches.
        assert (
            match_step(self._KEY, self._code(0), step=0, window=2, digits=6, algorithm="SHA1") == 0
        )

    @pytest.mark.parametrize("offset", [-1, 0, 1])
    def test_one_step_either_side_matches_at_the_default_window(self, offset: int) -> None:
        assert (
            match_step(
                self._KEY,
                self._code(1000 + offset),
                step=1000,
                window=1,
                digits=6,
                algorithm="SHA1",
            )
            == 1000 + offset
        )

    @pytest.mark.parametrize("offset", [-2, 2])
    def test_two_steps_away_misses_at_the_default_window(self, offset: int) -> None:
        assert (
            match_step(
                self._KEY,
                self._code(1000 + offset),
                step=1000,
                window=1,
                digits=6,
                algorithm="SHA1",
            )
            is None
        )

    def test_every_candidate_is_compared_in_constant_time(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: list[tuple[str, str]] = []

        def spy(a: str, b: str) -> bool:
            seen.append((a, b))
            return a == b

        monkeypatch.setattr(totp_module.hmac, "compare_digest", spy)
        # The current step's code: an early exit would stop at the second comparison.
        match_step(self._KEY, self._code(1000), step=1000, window=2, digits=6, algorithm="SHA1")

        assert len(seen) == 5

    def test_a_code_valid_at_two_steps_matches_the_later_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Spending the earlier step would let the same code pass again at the later one.
        monkeypatch.setattr(
            totp_module, "hotp", lambda key, step, **_: "111111" if step in (0, 2) else "000000"
        )

        assert match_step(self._KEY, "111111", step=1, window=1, digits=6, algorithm="SHA1") == 2


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("123456", "123456"),
        ("123 456", "123456"),
        ("12345", None),
        ("1234567", None),
        ("12345a", None),
        ("١٢٣٤٥٦", None),  # Arabic-Indic digits are digits, not ASCII ones
        ("", None),
    ],
)
def test_code_normalization(raw: str, expected: str | None) -> None:
    assert normalize_totp_code(raw, 6) == expected


@pytest.mark.parametrize(("algorithm", "size"), [("SHA1", 20), ("SHA256", 32), ("SHA512", 64)])
def test_the_secret_is_as_long_as_the_hash(algorithm: TotpAlgorithm, size: int) -> None:
    assert len(generate_totp_secret(algorithm)) == size


def test_the_uri_percent_encodes_the_label_and_carries_the_parameters() -> None:
    secret = bytes(range(20))
    uri = otpauth_uri(secret, issuer="Acme Co", account="ann@x.io", algorithm="SHA256", digits=8)
    parts = urlsplit(uri)

    assert parts.scheme == "otpauth"
    assert parts.netloc == "totp"
    assert parts.path == "/Acme%20Co:ann%40x.io"
    assert parse_qs(parts.query) == {
        "secret": [b32_secret(secret)],
        "issuer": ["Acme Co"],
        "algorithm": ["SHA256"],
        "digits": ["8"],
        "period": ["30"],
    }
    assert "=" not in b32_secret(secret)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"issuer": ""},
        {"issuer": "  "},
        {"issuer": None},
        {"issuer": "x", "digits": 5},
        {"issuer": "x", "digits": 9},
        {"issuer": "x", "window": 3},
        {"issuer": "x", "window": -1},
        {"issuer": "x", "algorithm": "MD5"},
        {"issuer": "x", "enrolment_ttl": timedelta(0)},
    ],
)
def test_the_config_refuses_values_outside_its_ranges(kwargs: dict[str, object]) -> None:
    with pytest.raises(CoreException):
        TotpConfig(**kwargs)  # type: ignore[arg-type]


class TestRecoveryCodes:
    _SVC = RecoveryCodeService(pepper=bytes(range(32)))

    def test_a_set_is_ten_distinct_fifty_bit_codes(self) -> None:
        codes = self._SVC.generate()

        assert len(codes) == len(set(codes)) == 10
        assert all(len(c) == 11 and c[5] == "-" for c in codes)
        assert all(self._SVC.digest(c) is not None for c in codes)

    def test_input_is_folded_before_hashing(self) -> None:
        digest = self._SVC.digest("ABCDE-01111")

        assert self._SVC.digest("abcde 0iIlL") == digest
        assert self._SVC.digest("ABCDEO1111") == digest

    @pytest.mark.parametrize("raw", ["ABCDE-0111", "ABCDE-011111", "ABCDE-0111U", ""])
    def test_what_cannot_be_a_code_has_no_digest(self, raw: str) -> None:
        assert self._SVC.digest(raw) is None

    def test_the_digest_is_keyed_by_the_pepper(self) -> None:
        other = RecoveryCodeService(pepper=bytes(range(1, 33)))

        assert other.digest("ABCDE-01111") != self._SVC.digest("ABCDE-01111")


def test_a_challenge_token_carries_at_least_16_random_bytes() -> None:
    assert ChallengeTokenConfig(length=16).length == 16

    with pytest.raises(CoreException, match="at least 16 bytes"):
        ChallengeTokenConfig(length=15)
