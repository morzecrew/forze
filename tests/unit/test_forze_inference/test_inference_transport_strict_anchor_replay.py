"""An adopting inference guard skips established destination origins built on another CA
anchor, and still admits a new destination under D5 anchoring."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import httpx

from forze.application.contracts.transport import TransportGuard, TransportPolicy
from forze_inference.http import InferenceHttpClient
from tests.support.tls_peer import make_pki


async def test_an_adopting_guard_skips_established_destination_origins(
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
    second_guard = MagicMock()
    second_guard.policy = TransportPolicy(ca_file=second_pki.ca_file)
    second_guard.policy_for.side_effect = lambda target: second_guard.policy
    second_guard.evidence = None
    client = InferenceHttpClient()
    await client.initialize(
        "https://models.example",
        transport_guard=first_guard,
        transport_target="forze_inference:m",
    )

    try:
        await client._InferenceHttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/v1")
        )
        await client.initialize(
            "https://models.example",
            transport_guard=second_guard,
            transport_target="forze_inference:m",
        )
        await client._InferenceHttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/v1")
        )

        assert not any(
            call.args[0].host == "first.example" for call in second_guard.check.call_args_list
        )
        assert not any(
            call.args[0].host == "first.example" for call in second_guard.admit.call_args_list
        )

        await client._InferenceHttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://new.example/v1")
        )

        assert any(
            call.args[0].host == "new.example" and call.args[0].accepts_context is False
            for call in second_guard.admit.call_args_list
        )

    finally:
        await client.close()


async def test_a_guard_on_the_same_anchor_re_admits_established_origins(
    tmp_path: Path,
) -> None:
    (tmp_path / "first").mkdir()
    first_pki = make_pki(tmp_path / "first")
    first_guard = TransportGuard(
        policy=TransportPolicy(ca_file=first_pki.ca_file),
        production=True,
    )
    second_guard = MagicMock()
    second_guard.policy = TransportPolicy(ca_file=first_pki.ca_file)
    second_guard.policy_for.side_effect = lambda target: second_guard.policy
    second_guard.evidence = None
    client = InferenceHttpClient()
    await client.initialize(
        "https://models.example",
        transport_guard=first_guard,
        transport_target="forze_inference:m",
    )

    try:
        await client._InferenceHttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/v1")
        )
        await client.initialize(
            "https://models.example",
            transport_guard=second_guard,
            transport_target="forze_inference:m",
        )
        await client._InferenceHttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://first.example/v2")
        )

        assert any(
            call.args[0].host == "first.example" for call in second_guard.check.call_args_list
        )
        assert any(
            call.args[0].host == "first.example" for call in second_guard.admit.call_args_list
        )

    finally:
        await client.close()
