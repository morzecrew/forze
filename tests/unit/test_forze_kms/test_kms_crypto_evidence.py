"""What each key backend reports about itself, read from configuration alone."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from forze.application.contracts.crypto import (
    COMPATIBLE,
    CryptoEvidence,
    CryptoEvidenceSource,
    CryptoPurpose,
    KeyCustody,
    assess,
)
from forze_kms.aws import AwsKmsKeyManagement
from forze_kms.gcp import GcpKmsKeyManagement
from forze_kms.local import LocalKeyManagement, LockableKeyManagement
from forze_kms.yc import YcKmsKeyManagement
from forze_mock import MockKeyManagement
from forze_vault import VaultTransitKeyManagement

# ----------------------- #

NOW = datetime(2027, 3, 1, 12, tzinfo=UTC)


class _Refusing:
    """A client double: reporting evidence must not reach the provider."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"evidence must not call the client ({name})")


_REMOTE: list[tuple[str, Any, str, str, dict[str, int]]] = [
    ("aws", AwsKmsKeyManagement(client=_Refusing()), "crypto.kms.aws", "aws-kms", {"key": 32}),
    (
        "aws-16",
        AwsKmsKeyManagement(client=_Refusing(), dek_bytes=16),
        "crypto.kms.aws",
        "aws-kms",
        {"key": 16},
    ),
    ("gcp", GcpKmsKeyManagement(client=_Refusing()), "crypto.kms.gcp", "gcp-kms", {"key": 32}),
    (
        "yc",
        YcKmsKeyManagement(client=_Refusing(), dek_bytes=16),
        "crypto.kms.yc",
        "yandex-cloud-kms",
        {"key": 16},
    ),
    (
        "vault",
        VaultTransitKeyManagement(client=_Refusing()),
        "crypto.kms.vault",
        "vault-transit",
        {},
    ),
]


def _only(backend: Any, component: str) -> CryptoEvidence:
    assert isinstance(backend, CryptoEvidenceSource)
    (record,) = backend.crypto_evidence()
    assert (record.component, record.purpose) == (component, CryptoPurpose.KEY_WRAP)
    return record


def _key_wrap(record: CryptoEvidence) -> tuple[str, str]:
    (finding,) = [
        f for f in assess(COMPATIBLE, [record], now=NOW).findings if f.requirement == "key_wrap"
    ]
    return finding.status, finding.reason


# ....................... #


@pytest.mark.parametrize(
    ("backend", "component", "implementation", "parameters"),
    [case[1:] for case in _REMOTE],
    ids=[case[0] for case in _REMOTE],
)
def test_a_remote_backend_reports_remote_custody_and_no_suite(
    backend: Any, component: str, implementation: str, parameters: dict[str, int]
) -> None:
    record = _only(backend, component)

    assert record.implementation == implementation
    assert record.custody is KeyCustody.REMOTE
    assert record.configured_suite is None
    assert dict(record.parameters) == parameters
    assert not record.synthetic
    assert _key_wrap(record) == ("pass", "satisfied")


@pytest.mark.parametrize("locked", [True, False], ids=["locked", "unlocked"])
def test_the_local_backends_report_their_wrap_format(locked: bool) -> None:
    lockable = LockableKeyManagement()

    if not locked:
        lockable.unlock({"k1": b"k" * 32})

    for backend in (LocalKeyManagement(keys={"k1": b"k" * 32}), lockable):
        record = _only(backend, "crypto.kms.local")

        assert record.implementation == "forze_kms.local"
        assert record.configured_suite == "kms/local-v2"
        assert record.custody is KeyCustody.SOFTWARE
        assert dict(record.parameters) == {"key": 32}
        assert _key_wrap(record) == ("pass", "satisfied")


def test_the_mock_backend_reports_synthetic_evidence_that_fails() -> None:
    record = _only(MockKeyManagement(), "crypto.kms.mock")

    assert record.synthetic
    assert record.custody is KeyCustody.NONE
    assert _key_wrap(record) == ("fail", "synthetic")


def test_each_backend_kind_names_its_records_apart() -> None:
    # An exemption names a component, so one backend's must never name another's.
    backends = [case[1] for case in _REMOTE if case[0] != "aws-16"]
    backends += [LocalKeyManagement(keys={"k1": b"k" * 32}), MockKeyManagement()]
    components = [record.component for b in backends for record in b.crypto_evidence()]

    assert len(set(components)) == len(components) == 6
