"""The contract of the typed ML-DSA keys in :mod:`forze.base.crypto.mldsa`."""

from __future__ import annotations

import copy
import pickle
from collections.abc import Callable
from typing import Any

import pytest
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric import mldsa as pyca_mldsa

from forze.base.crypto import mldsa, selftest
from forze.base.crypto.mldsa import MlDsaSigningKey, MlDsaVerifyingKey
from forze.base.crypto.selftest import NativeSelfTest
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives.entropy_source import bind_secret_entropy
from tests.support.acvp import load

# ----------------------- #

_SETS = ("ml-dsa-44", "ml-dsa-65", "ml-dsa-87")
_SIZES = {"ml-dsa-44": (1312, 2420), "ml-dsa-65": (1952, 3309), "ml-dsa-87": (2592, 4627)}
_SEED = bytes(range(32))


class _Unreachable:
    """Stands in for every ``cryptography`` ML-DSA entry point: reaching it fails the test."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"the native call {name} was reached")

    @classmethod
    def from_seed_bytes(cls, data: bytes) -> Any:
        raise AssertionError("the native seed load was reached")

    @classmethod
    def from_public_bytes(cls, data: bytes) -> Any:
        raise AssertionError("the native public-key load was reached")


@pytest.fixture
def unreachable(monkeypatch: pytest.MonkeyPatch) -> Callable[[str], tuple[Any, Any]]:
    """Swap one parameter set's ``cryptography`` classes for :class:`_Unreachable`.

    Returns keys built over the double, so a refusal that reaches the backend fails. The
    self-test runs first, on the real backend: it is kept for the process.
    """

    selftest.native_self_test()

    def arm(parameter_set: str) -> tuple[Any, Any]:
        monkeypatch.setitem(mldsa._PYCA, parameter_set, (_Unreachable, _Unreachable))
        monkeypatch.setattr(pyca_mldsa, "MLDSAMuHasher", _Unreachable)

        return (
            MlDsaSigningKey(parameter_set, key=_Unreachable()),  # type: ignore[arg-type]
            MlDsaVerifyingKey(parameter_set, key=_Unreachable()),  # type: ignore[arg-type]
        )

    return arm


def _refused(call: Callable[[], object], code: str, kind: ExceptionKind) -> None:
    with pytest.raises(CoreException) as excinfo:
        call()

    assert (excinfo.value.code, excinfo.value.kind) == (code, kind)


_KEY_INVALID = ("core.crypto.key_invalid", ExceptionKind.VALIDATION)
_ARGUMENT_INVALID = ("core.crypto.pq_argument_invalid", ExceptionKind.VALIDATION)
_SIGNATURE_INVALID = ("core.crypto.signature_invalid", ExceptionKind.AUTHENTICATION)


# ....................... #


@pytest.mark.parametrize("parameter_set", _SETS)
def test_every_size_is_refused_before_the_native_call(
    parameter_set: str, unreachable: Callable[[str], tuple[Any, Any]]
) -> None:
    public_size, signature_size = _SIZES[parameter_set]
    signing, verifying = unreachable(parameter_set)
    good_signature = bytes(signature_size)

    for seed in (bytes(31), bytes(33), b""):
        _refused(lambda s=seed: MlDsaSigningKey.from_seed(parameter_set, s), *_KEY_INVALID)

    for raw in (bytes(public_size - 1), bytes(public_size + 1)):
        _refused(lambda r=raw: MlDsaVerifyingKey.from_public_bytes(parameter_set, r), *_KEY_INVALID)

    for signature in (bytes(signature_size - 1), bytes(signature_size + 1)):
        _refused(lambda s=signature: verifying.verify(s, b"m"), *_SIGNATURE_INVALID)
        _refused(lambda s=signature: verifying.verify_mu(s, bytes(64)), *_SIGNATURE_INVALID)

    for mu in (bytes(32), bytes(63), bytes(65)):
        _refused(lambda m=mu: verifying.verify_mu(good_signature, m), *_SIGNATURE_INVALID)
        _refused(lambda m=mu: signing.sign_mu(m), *_ARGUMENT_INVALID)

    too_long = bytes(256)
    _refused(lambda: verifying.verify(good_signature, b"m", context=too_long), *_SIGNATURE_INVALID)
    _refused(lambda: signing.sign(b"m", context=too_long), *_ARGUMENT_INVALID)
    _refused(lambda: verifying.mu_hasher(context=too_long), *_ARGUMENT_INVALID)


def test_an_unknown_parameter_set_is_refused() -> None:
    _refused(lambda: MlDsaSigningKey.from_seed("ml-dsa-99", _SEED), *_KEY_INVALID)  # type: ignore[arg-type]
    _refused(lambda: MlDsaVerifyingKey.from_public_bytes("ml-dsa-99", bytes(1952)), *_KEY_INVALID)  # type: ignore[arg-type]


def test_a_key_of_another_parameter_set_is_refused_at_construction() -> None:
    key = MlDsaSigningKey.from_seed("ml-dsa-65", _SEED)

    _refused(
        lambda: MlDsaVerifyingKey("ml-dsa-44", key=key.verifying_key()._key),
        *_KEY_INVALID,
    )
    _refused(lambda: MlDsaSigningKey("ml-dsa-87", key=key._key), *_KEY_INVALID)


@pytest.mark.parametrize("parameter_set", _SETS)
def test_a_255_byte_context_signs_and_verifies(parameter_set: str) -> None:
    key = MlDsaSigningKey.from_seed(parameter_set, _SEED)  # type: ignore[arg-type]
    context = bytes(255)

    signature = key.sign(b"m", context=context)

    assert len(signature) == _SIZES[parameter_set][1]
    key.verifying_key().verify(signature, b"m", context=context)


@pytest.mark.parametrize("parameter_set", _SETS)
def test_message_context_and_mu_are_separate_operations(parameter_set: str) -> None:
    key = MlDsaSigningKey.from_seed(parameter_set, _SEED)  # type: ignore[arg-type]
    public = key.verifying_key()

    with_a = key.sign(b"m", context=b"a")
    public.verify(with_a, b"m", context=b"a")
    _refused(lambda: public.verify(with_a, b"m", context=b"b"), *_SIGNATURE_INVALID)
    _refused(lambda: public.verify(with_a, b"m"), *_SIGNATURE_INVALID)

    plain = key.sign(b"m")
    public.verify(plain, b"m")
    _refused(lambda: public.verify(plain, b"m", context=b"a"), *_SIGNATURE_INVALID)

    hasher = public.mu_hasher(context=b"a")
    hasher.update(b"m")
    mu = hasher.finalize()
    over_mu = key.sign_mu(mu)
    public.verify(over_mu, b"m", context=b"a")
    public.verify_mu(over_mu, mu)
    public.verify_mu(with_a, mu)


def test_the_mu_hasher_takes_the_message_in_parts_and_copies() -> None:
    public = MlDsaSigningKey.from_seed("ml-dsa-65", _SEED).verifying_key()
    whole = public.mu_hasher(context=b"c")
    whole.update(b"head-tail")

    parts = public.mu_hasher(context=b"c")
    parts.update(b"head-")
    branch = parts.copy()
    parts.update(b"tail")
    branch.update(b"other")

    expected = whole.finalize()

    assert len(expected) == 64
    assert parts.finalize() == expected
    assert branch.finalize() != expected


def test_a_flipped_bit_is_refused_as_an_invalid_signature() -> None:
    key = MlDsaSigningKey.from_seed("ml-dsa-65", _SEED)
    signature = key.sign(b"m")

    _refused(
        lambda: key.verifying_key().verify(bytes([signature[0] ^ 1]) + signature[1:], b"m"),
        *_SIGNATURE_INVALID,
    )


def test_signing_is_hedged() -> None:
    key = MlDsaSigningKey.from_seed("ml-dsa-65", _SEED)

    assert key.sign(b"m") != key.sign(b"m")


@pytest.mark.parametrize("parameter_set", _SETS)
def test_the_seed_round_trips(parameter_set: str) -> None:
    key = MlDsaSigningKey.from_seed(parameter_set, _SEED)  # type: ignore[arg-type]
    again = MlDsaSigningKey.from_seed(parameter_set, key.seed())  # type: ignore[arg-type]
    public = MlDsaVerifyingKey.from_public_bytes(parameter_set, key.verifying_key().public_bytes())  # type: ignore[arg-type]

    assert key.seed() == _SEED
    assert again.verifying_key().public_bytes() == key.verifying_key().public_bytes()
    public.verify(again.sign(b"m"), b"m")


def test_repr_carries_no_key_bytes() -> None:
    key = MlDsaSigningKey.from_seed("ml-dsa-65", _SEED)
    public = key.verifying_key()

    assert repr(key) == "MlDsaSigningKey(parameter_set='ml-dsa-65')"
    assert repr(public) == "MlDsaVerifyingKey(parameter_set='ml-dsa-65')"
    assert "hasher" not in repr(public.mu_hasher())


def test_a_signing_key_is_never_pickled_or_copied() -> None:
    key = MlDsaSigningKey.from_seed("ml-dsa-65", _SEED)

    for leak in (pickle.dumps, copy.copy, copy.deepcopy):
        with pytest.raises(TypeError, match="never pickled"):
            leak(key)


class _KnownSeed:
    """A ``SecretEntropy`` that answers with one known seed and records each request."""

    def __init__(self, seed: bytes) -> None:
        self.seed = seed
        self.asked: list[int] = []

    def secret_bytes(self, n: int) -> bytes:
        self.asked.append(n)

        return self.seed


def test_generate_draws_its_seed_from_the_secret_entropy_seam() -> None:
    _, doc = load("ml-dsa-keygen.json")
    group = next(g for g in doc["testGroups"] if g["parameterSet"] == "ML-DSA-65")
    vector = group["tests"][0]
    entropy = _KnownSeed(bytes.fromhex(vector["seed"]))

    with bind_secret_entropy(entropy):
        key = MlDsaSigningKey.generate("ml-dsa-65")

    assert entropy.asked == [32]
    assert key.verifying_key().public_bytes() == bytes.fromhex(vector["pk"])


class _RefusingBackend:
    @classmethod
    def from_seed_bytes(cls, data: bytes) -> Any:
        raise UnsupportedAlgorithm("ML-DSA is not supported by this backend")

    @classmethod
    def from_public_bytes(cls, data: bytes) -> Any:
        raise UnsupportedAlgorithm("ML-DSA is not supported by this backend")


def test_construction_is_refused_unless_the_self_test_passed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real = MlDsaSigningKey.from_seed("ml-dsa-65", _SEED)
    raw_public = real.verifying_key().public_bytes()
    report = NativeSelfTest(
        cryptography_version="50.0.0",
        openssl_version="OpenSSL 3.0.0",
        results={"ml-dsa-65": "unsupported", "ml-dsa-44": "failed"},
    )
    monkeypatch.setattr(selftest, "native_self_test", lambda: report)
    unsupported = ("core.crypto.native_unsupported", ExceptionKind.CONFIGURATION)

    _refused(lambda: MlDsaSigningKey("ml-dsa-65", key=real._key), *unsupported)
    _refused(lambda: real.verifying_key(), *unsupported)

    # The loaders refuse before the backend, which here refuses every operation as pyca 47 does.
    for parameter_set in ("ml-dsa-44", "ml-dsa-65"):
        monkeypatch.setitem(mldsa._PYCA, parameter_set, (_RefusingBackend, _RefusingBackend))

    _refused(lambda: MlDsaSigningKey.generate("ml-dsa-65"), *unsupported)
    _refused(lambda: MlDsaSigningKey.from_seed("ml-dsa-65", _SEED), *unsupported)
    _refused(lambda: MlDsaVerifyingKey.from_public_bytes("ml-dsa-65", raw_public), *unsupported)
    _refused(lambda: MlDsaSigningKey.from_seed("ml-dsa-44", _SEED), *unsupported)


class _ValueRefusingBackend:
    @classmethod
    def from_seed_bytes(cls, data: bytes) -> Any:
        raise ValueError("refused by the backend")

    @classmethod
    def from_public_bytes(cls, data: bytes) -> Any:
        raise ValueError("refused by the backend")


def test_bytes_the_backend_refuses_to_load_are_key_invalid(monkeypatch: pytest.MonkeyPatch) -> None:
    selftest.native_self_test()
    monkeypatch.setitem(mldsa._PYCA, "ml-dsa-65", (_ValueRefusingBackend, _ValueRefusingBackend))

    _refused(lambda: MlDsaSigningKey.from_seed("ml-dsa-65", _SEED), *_KEY_INVALID)
    _refused(lambda: MlDsaVerifyingKey.from_public_bytes("ml-dsa-65", bytes(1952)), *_KEY_INVALID)
