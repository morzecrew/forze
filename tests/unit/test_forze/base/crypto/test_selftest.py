"""The native self-test in :mod:`forze.base.crypto.selftest`.

Each test that runs the self-test against a double clears the per-process result before and
after, so no other test sees a status a double produced.
"""

from __future__ import annotations

import hashlib
import subprocess
import sys
from collections.abc import Iterator
from typing import Any

import cryptography
import pytest
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.backends.openssl import backend
from cryptography.hazmat.primitives import asymmetric
from cryptography.hazmat.primitives.asymmetric import mldsa as pyca_mldsa
from cryptography.hazmat.primitives.asymmetric import mlkem as pyca_mlkem

from forze.base.crypto import selftest
from forze.base.crypto.selftest import ensure_native, native_self_test
from forze.base.exceptions import CoreException, ExceptionKind
from tests.support.acvp import load

# ----------------------- #

_ALL = ("ml-kem-768", "ml-kem-1024", "ml-dsa-44", "ml-dsa-65", "ml-dsa-87")


@pytest.fixture
def fresh() -> Iterator[None]:
    native_self_test.cache_clear()
    yield
    native_self_test.cache_clear()


def _passed_except(**statuses: str) -> dict[str, str]:
    expected = dict.fromkeys(_ALL, "passed")
    expected.update({name.replace("_", "-"): status for name, status in statuses.items()})

    return expected


# ....................... #


@pytest.mark.usefixtures("fresh")
def test_every_primitive_passes_on_the_installed_build() -> None:
    report = native_self_test()

    assert dict(report.results) == _passed_except()
    assert report.cryptography_version == cryptography.__version__
    assert report.openssl_version == backend.openssl_version_text()

    for primitive in _ALL:
        ensure_native(primitive)  # type: ignore[arg-type]


@pytest.mark.usefixtures("fresh")
def test_the_report_cannot_be_changed_by_a_caller() -> None:
    with pytest.raises(TypeError):
        native_self_test().results["ml-dsa-65"] = "passed"  # type: ignore[index]


class _Refusing:
    """A build that imports ML-DSA-65 and refuses every operation, as pyca 47 does."""

    @classmethod
    def from_seed_bytes(cls, data: bytes) -> Any:
        raise UnsupportedAlgorithm("ML-DSA-65 is not supported by this backend")


@pytest.mark.usefixtures("fresh")
def test_a_refused_operation_is_unsupported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pyca_mldsa, "MLDSA65PrivateKey", _Refusing)

    assert dict(native_self_test().results) == _passed_except(ml_dsa_65="unsupported")

    ensure_native("ml-dsa-44")

    with pytest.raises(CoreException) as excinfo:
        ensure_native("ml-dsa-65")

    error = excinfo.value

    assert (error.kind, error.code) == (
        ExceptionKind.CONFIGURATION,
        "core.crypto.native_unsupported",
    )
    assert "ml-dsa-65 is unsupported" in error.summary
    assert cryptography.__version__ in error.summary
    assert backend.openssl_version_text() in error.summary


@pytest.mark.usefixtures("fresh")
def test_a_missing_attribute_is_unsupported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delattr(pyca_mlkem, "MLKEM1024PrivateKey")
    monkeypatch.delattr(pyca_mldsa, "MLDSAMuHasher")  # the shape of pyca 48 and 49

    assert dict(native_self_test().results) == _passed_except(
        ml_kem_1024="unsupported",
        ml_dsa_44="unsupported",
        ml_dsa_65="unsupported",
        ml_dsa_87="unsupported",
    )


@pytest.mark.usefixtures("fresh")
def test_a_missing_module_is_unsupported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delattr(asymmetric, "mlkem")
    monkeypatch.setitem(sys.modules, "cryptography.hazmat.primitives.asymmetric.mlkem", None)

    assert dict(native_self_test().results) == _passed_except(
        ml_kem_768="unsupported", ml_kem_1024="unsupported"
    )


@pytest.mark.usefixtures("fresh")
def test_a_wrong_known_answer_is_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    for primitive in ("ml-kem-768", "ml-dsa-87"):
        seed, _ = selftest._KNOWN_ANSWERS[primitive]  # type: ignore[index]
        monkeypatch.setitem(selftest._KNOWN_ANSWERS, primitive, (seed, "00" * 32))  # type: ignore[arg-type]

    assert dict(native_self_test().results) == _passed_except(
        ml_kem_768="failed", ml_dsa_87="failed"
    )

    with pytest.raises(CoreException, match="ml-kem-768 is failed"):
        ensure_native("ml-kem-768")


class _Erring:
    """A build whose ML-DSA-87 load raises an error that is not ``UnsupportedAlgorithm``."""

    @classmethod
    def from_seed_bytes(cls, data: bytes) -> Any:
        raise RuntimeError("backend error")


@pytest.mark.usefixtures("fresh")
def test_an_unexpected_error_is_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pyca_mldsa, "MLDSA87PrivateKey", _Erring)

    assert dict(native_self_test().results) == _passed_except(ml_dsa_87="failed")


# The real classes, taken before any test swaps them, for the doubles below to wrap.
_MLDSA44 = pyca_mldsa.MLDSA44PrivateKey
_MLKEM768 = pyca_mlkem.MLKEM768PrivateKey


class _Delegate:
    def __init__(self, inner: Any) -> None:
        self.inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)


class _AcceptingPublicKey(_Delegate):
    """A real ML-DSA public key whose ``verify`` accepts every signature."""

    def verify(self, *args: Any) -> None:
        return None


class _AcceptingKey(_Delegate):
    @classmethod
    def from_seed_bytes(cls, data: bytes) -> Any:
        return cls(_MLDSA44.from_seed_bytes(data))

    def public_key(self) -> Any:
        return _AcceptingPublicKey(self.inner.public_key())


class _NoRejectionKey(_Delegate):
    """A real ML-KEM-768 key that decapsulates every ciphertext to the last secret."""

    @classmethod
    def from_seed_bytes(cls, data: bytes) -> Any:
        return cls(_MLKEM768.from_seed_bytes(data))

    def public_key(self) -> Any:
        return self

    def public_bytes_raw(self) -> bytes:
        return self.inner.public_key().public_bytes_raw()

    def encapsulate(self) -> tuple[bytes, bytes]:
        self.secret, ciphertext = self.inner.public_key().encapsulate()

        return self.secret, ciphertext

    def decapsulate(self, ciphertext: bytes) -> bytes:
        return self.secret


@pytest.mark.usefixtures("fresh")
def test_a_backend_that_accepts_a_modified_input_is_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_hasher = pyca_mldsa.MLDSAMuHasher
    monkeypatch.setattr(pyca_mldsa, "MLDSA44PrivateKey", _AcceptingKey)
    monkeypatch.setattr(
        pyca_mldsa,
        "MLDSAMuHasher",
        lambda public, context: real_hasher(getattr(public, "inner", public), context),
    )
    monkeypatch.setattr(pyca_mlkem, "MLKEM768PrivateKey", _NoRejectionKey)

    assert dict(native_self_test().results) == _passed_except(
        ml_kem_768="failed", ml_dsa_44="failed"
    )


@pytest.mark.usefixtures("fresh")
def test_the_checks_run_once_per_process(monkeypatch: pytest.MonkeyPatch) -> None:
    runs: list[str] = []
    real = selftest._CHECKS["ml-kem-768"]

    def counted(primitive: Any) -> bool:
        runs.append(primitive)

        return real(primitive)

    monkeypatch.setitem(selftest._CHECKS, "ml-kem-768", counted)

    for _ in range(3):
        native_self_test()
        ensure_native("ml-kem-768")

    assert runs == ["ml-kem-768"]


def test_importing_the_crypto_package_runs_no_check() -> None:
    code = """
import cryptography.hazmat.primitives.asymmetric.mldsa as m
import cryptography.hazmat.primitives.asymmetric.mlkem as k

calls = []

class Armed:
    @classmethod
    def from_seed_bytes(cls, data):
        calls.append(data)
        raise AssertionError("a check ran")

for name in ("MLDSA44PrivateKey", "MLDSA65PrivateKey", "MLDSA87PrivateKey"):
    setattr(m, name, Armed)
for name in ("MLKEM768PrivateKey", "MLKEM1024PrivateKey"):
    setattr(k, name, Armed)

import forze.base.crypto
import forze.base.crypto.mldsa
import forze.base.crypto.selftest as s

assert calls == [], calls
assert s.native_self_test.cache_info().misses == 0, s.native_self_test.cache_info()
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)

    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("primitive", _ALL)
def test_the_known_answers_are_acvp_key_generation_vectors(primitive: str) -> None:
    seed, digest = selftest._KNOWN_ANSWERS[primitive]  # type: ignore[index]
    family, size = primitive.upper().rsplit("-", 1)
    _, doc = load(f"{family.lower()}-keygen.json")
    tests = next(g for g in doc["testGroups"] if g["parameterSet"] == f"{family}-{size}")["tests"]

    if family == "ML-KEM":
        vectors = {(t["d"] + t["z"]).lower(): t["ek"] for t in tests}
    else:
        vectors = {t["seed"].lower(): t["pk"] for t in tests}

    assert hashlib.sha256(bytes.fromhex(vectors[seed])).hexdigest() == digest
