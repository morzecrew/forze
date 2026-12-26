"""An adopting strict guard skips an already-open service leg built on another CA anchor, and
admits a newly declared service on its own anchor."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
)
from forze.application.contracts.transport import (
    KEX_UNMET,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TransportEvidence,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.contracts.transport import guard as guard_module
from forze.application.contracts.transport import policy as policy_module
from forze.application.contracts.transport.kex import KexObservation
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_http.kernel.client import HttpClient
from tests.support.tls_peer import make_pki


def _strict_guard(
    ca_file: str,
) -> tuple[TransportGuard, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger()
    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
    )
    evidence = TransportEvidence(
        ledger=ledger,
        policy=CryptoPolicy(
            name="app/1",
            requirements=(kex,),
            mode="enforce",
            evidence_ttl=timedelta(minutes=15),
        ),
        probe_timeout=5.0,
    )

    return (
        TransportGuard(
            policy=TransportPolicy(enforce=True, ca_file=ca_file),
            evidence=evidence,
            production=True,
        ),
        ledger,
    )


def _strict_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(guard_module, "kex_capable", lambda: True)
    monkeypatch.setattr(policy_module, "openssl_groups", lambda suites: "X25519MLKEM768")
    monkeypatch.setattr(policy_module, "hold", lambda context, suites: None)
    monkeypatch.setattr(evidence_module, "held_groups", lambda _: ("x25519mlkem768",))
    monkeypatch.setattr(
        evidence_module,
        "_probe_within",
        lambda *args, **kwargs: KexObservation(
            verification="passed",
            negotiated="x25519mlkem768",
            observed_at=utcnow(),
        ),
    )


def _spy_guard(ca_file: str | None) -> MagicMock:
    guard = MagicMock()
    guard.policy = TransportPolicy(ca_file=ca_file)
    guard.policy_for.side_effect = lambda target: guard.policy
    guard.evidence = None
    return guard


async def test_an_adopting_strict_guard_skips_an_established_leg_on_another_anchor(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    _strict_probe(monkeypatch)
    first_guard, first_ledger = _strict_guard(first_pki.ca_file)
    second_guard, second_ledger = _strict_guard(second_pki.ca_file)
    client = HttpClient()
    await client.initialize()

    try:
        client.admit_service(
            "https://first.example/a",
            target="http_service:a",
            transport_guard=first_guard,
        )

        first = first_ledger.current("http_service:a", CryptoPurpose.TRANSPORT)
        assert first is not None and first.verification == "passed"

        client.admit_service(
            "https://second.example/b",
            target="http_service:b",
            transport_guard=second_guard,
        )

        second = second_ledger.current("http_service:b", CryptoPurpose.TRANSPORT)
        assert second is not None and second.verification == "passed"

    finally:
        await client.close()


async def test_http_skips_established_legs_on_the_admit_and_refusal_paths(
    tmp_path: Path,
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    first_guard = TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file=first_pki.ca_file),
        production=True,
    )
    second_guard = TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file=second_pki.ca_file),
        production=True,
    )
    third_guard = TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file=second_pki.ca_file),
        production=True,
    )
    client = HttpClient()
    await client.initialize()

    try:
        client.admit_service(
            "https://a.example",
            target="http_service:a",
            transport_guard=first_guard,
        )
        client.admit_service(
            "https://b.example",
            target="http_service:b",
            transport_guard=second_guard,
        )
        client.admit_service("https://a.example", target="http_service:a")

        assert ("https://a.example", "http_service:a") in client._HttpClient__admitted  # type: ignore[attr-defined]

        with pytest.raises(CoreException) as caught:
            client.admit_service(
                "http://c.example",
                target="http_service:c",
                transport_guard=third_guard,
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {
            "target": "http_service:c",
            "rules": [PLAINTEXT],
        }
        assert [each[:2] for each in client._HttpClient__refused] == [  # type: ignore[attr-defined]
            ("http://c.example", "http_service:c")
        ]

    finally:
        await client.close()


async def test_an_adopting_strict_guard_skips_an_established_destination_origin(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    _strict_probe(monkeypatch)
    first_guard, _ = _strict_guard(first_pki.ca_file)
    second_guard, _ = _strict_guard(second_pki.ca_file)
    client = HttpClient()
    await client.initialize(transport_guard=first_guard, transport_target="forze_http:anchored")

    try:
        await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/a")
        )
        await client.initialize(
            transport_guard=second_guard, transport_target="forze_http:anchored"
        )
        await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/b")
        )

        with pytest.raises(CoreException) as caught:
            await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
                httpx.Request("GET", "https://new.example/a")
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {
            "target": "forze_http:anchored",
            "rules": [KEX_UNMET],
        }

    finally:
        await client.close()


async def test_a_new_destination_under_a_shared_target_name_is_admitted_with_anchoring(
    tmp_path: Path,
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    first_guard = TransportGuard(
        policy=TransportPolicy(ca_file=first_pki.ca_file),
        production=True,
    )
    second_guard = _spy_guard(second_pki.ca_file)
    client = HttpClient()
    await client.initialize(transport_guard=first_guard, transport_target="forze_http:shared")

    try:
        client.admit_service(
            "https://first.example/a",
            target="forze_http:shared",
            transport_guard=first_guard,
        )
        await client.initialize(transport_guard=second_guard, transport_target="forze_http:shared")
        await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://new.example/a")
        )

        assert second_guard.admit.call_count == 1
        leg = second_guard.admit.call_args.args[0]
        assert leg.host == "new.example"
        assert leg.accepts_context is False

    finally:
        await client.close()


async def test_a_new_destination_under_a_shared_target_name_is_refused_by_a_strict_guard(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    _strict_probe(monkeypatch)
    first_guard, _ = _strict_guard(first_pki.ca_file)
    second_guard, _ = _strict_guard(second_pki.ca_file)
    client = HttpClient()
    await client.initialize(transport_guard=first_guard, transport_target="forze_http:shared")

    try:
        client.admit_service(
            "https://first.example/a",
            target="forze_http:shared",
            transport_guard=first_guard,
        )
        await client.initialize(transport_guard=second_guard, transport_target="forze_http:shared")

        with pytest.raises(CoreException) as caught:
            await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
                httpx.Request("GET", "https://new.example/a")
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {
            "target": "forze_http:shared",
            "rules": [KEX_UNMET],
        }

    finally:
        await client.close()


async def test_an_established_destination_re_admits_under_a_guard_on_the_same_anchor(
    tmp_path: Path,
) -> None:
    (tmp_path / "first").mkdir()
    first_pki = make_pki(tmp_path / "first")
    first_guard = TransportGuard(
        policy=TransportPolicy(ca_file=first_pki.ca_file),
        production=True,
    )
    second_guard = _spy_guard(first_pki.ca_file)
    client = HttpClient()
    await client.initialize(transport_guard=first_guard, transport_target="forze_http:anchored")

    try:
        await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/a")
        )
        await client.initialize(
            transport_guard=second_guard, transport_target="forze_http:anchored"
        )
        await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/b")
        )

        assert second_guard.admit.call_args_list[-1].args[0].host == "first.example"
        assert second_guard.admit.call_args_list[-1].args[0].accepts_context is True

    finally:
        await client.close()


async def test_a_skipped_base_leg_keeps_its_refusal(tmp_path: Path) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    first_pki = make_pki(tmp_path / "first")
    second_pki = make_pki(tmp_path / "second")
    initial = TransportGuard(
        policy=TransportPolicy(ca_file=first_pki.ca_file),
        production=True,
    )
    enforcing = TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file=first_pki.ca_file),
        production=True,
    )
    replacement = TransportGuard(
        policy=TransportPolicy(ca_file=second_pki.ca_file),
        production=True,
    )
    client = HttpClient()
    client.admit_service(
        "http://a.example",
        target="forze_http:base",
        transport_guard=initial,
    )
    await client.initialize(
        "http://a.example",
        transport_guard=initial,
        transport_target="forze_http:base",
    )

    try:
        with pytest.raises(CoreException) as caught:
            await client.initialize(
                transport_guard=enforcing,
                transport_target="forze_http:base",
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {
            "target": "forze_http:base",
            "rules": [PLAINTEXT],
        }
        refused = client._HttpClient__refused  # type: ignore[attr-defined]
        assert [(each[:2], each[3]) for each in refused] == [
            (("http://a.example", "forze_http:base"), True)
        ]

        await client.initialize(
            transport_guard=replacement,
            transport_target="forze_http:base",
        )

        assert [(each[:2], each[3]) for each in client._HttpClient__refused] == [  # type: ignore[attr-defined]
            (("http://a.example", "forze_http:base"), True)
        ]

    finally:
        await client.close()
