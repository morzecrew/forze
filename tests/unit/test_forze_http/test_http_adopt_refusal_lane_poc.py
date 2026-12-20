"""Proof that a refused guard adoption never judges an orphan held-lane context."""

from __future__ import annotations

import ssl
from typing import Any

import httpx
import pytest

from forze.application.contracts.transport import (
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import (
    guard as guard_module,
)
from forze.application.contracts.transport import (
    kex as kex_module,
)
from forze.application.contracts.transport import (
    policy as policy_module,
)
from forze.base.exceptions import CoreException
from forze_http.kernel.client.client import HttpClient


class _StrictEvidence:
    """A strict transport evidence stand-in for a kex-capable runtime."""

    def strict_groups(self, target: str) -> tuple[str, ...] | None:
        return ("x25519mlkem768",) if target == "http_service:ledger" else None

    def admitted(
        self,
        leg: Any,
        transport: Any,
        *,
        tenant: Any = None,
        context: ssl.SSLContext | None = None,
        refusing: bool = False,
        alternative: bool = False,
    ) -> bool:
        return context is not None and kex_module.held_groups(context) is not None

    def forget(self, owner: Any) -> None:
        return None


def _fake_kex_capable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(guard_module, "kex_capable", lambda: True)
    monkeypatch.setattr(policy_module, "openssl_groups", lambda suites: ":".join(suites))

    def hold(context: ssl.SSLContext, suites: Any) -> None:
        kex_module._HELD[context] = tuple(suites)
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.options |= ssl.OP_NO_TICKET

    monkeypatch.setattr(policy_module, "hold", hold)


async def test_a_refused_adoption_never_admits_on_the_old_shared_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _fake_kex_capable(monkeypatch)
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    enforcing = TransportGuard(
        policy=TransportPolicy(enforce=True),
        production=True,
        evidence=_StrictEvidence(),
    )
    client = HttpClient()
    await client.initialize("http://api.example", transport_guard=TransportGuard())
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        # The enforcing guard refuses the plaintext base leg during __adopt, after the new
        # strict guard built a held-lane context for the ledger service.
        with pytest.raises(CoreException) as refused:
            client.admit_service(
                "https://ledger.example",
                target="http_service:ledger",
                transport_guard=enforcing,
            )

        assert refused.value.code == TRANSPORT_REFUSED

        # The request runs on the old report-only shared connection, not on the orphaned held
        # context; it must be refused rather than probed against a context it never uses.
        with pytest.raises(CoreException) as caught:
            await client.request("GET", "https://ledger.example/entries")

        assert caught.value.code == TRANSPORT_REFUSED
        assert sent == []

    finally:
        await client.close()
