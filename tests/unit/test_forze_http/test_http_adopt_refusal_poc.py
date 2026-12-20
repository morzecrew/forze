"""Proof for PR #1182 finding 2: a refused guard adoption leaves nothing admitted under the old guard."""

from __future__ import annotations

import httpx
import pytest

from forze.application.contracts.transport import (
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_http.kernel.client.client import HttpClient


async def test_a_refused_guard_adoption_leaves_no_request_admitted_under_the_old_guard() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200)

    report_only = TransportGuard()
    enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
    client = HttpClient()
    await client.initialize(
        "https://api.example",
        transport=httpx.MockTransport(handler),
        transport_guard=report_only,
    )

    try:
        with pytest.raises(CoreException) as refused:
            client.admit_service(
                "http://ledger.example",
                target="http_service:ledger",
                transport_guard=enforcing,
            )

        assert refused.value.code == TRANSPORT_REFUSED

        # The enforcing guard refused this service's leg; the report-only guard that stayed in
        # force must not admit a request under it.
        with pytest.raises(CoreException) as caught:
            await client.request("GET", "http://ledger.example/entries")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:ledger", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()
