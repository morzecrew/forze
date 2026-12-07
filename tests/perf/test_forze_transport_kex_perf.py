"""Key-exchange evidence on the request path, and what a hybrid handshake costs.

Perf tier (``@pytest.mark.perf``): excluded from ``just test``; run via ``just perf``.

What is measured:

- ``test_http_request_benchmark``: one request through an HTTP client whose guard records
  evidence, with the per-response observation off and on. A pooled connection is reported once,
  so the steady state is what every later response pays: a lookup and a set membership test.
- ``test_tls_handshake_benchmark``: connect, complete a TLS 1.3 handshake on a classical group
  and on ``X25519MLKEM768``, and close, against an in-process peer. p50, p95 and p99 are saved
  in each run's ``extra_info``; there is no threshold. Needs Python 3.15 with OpenSSL 3.5.

Run only these benchmarks::

    just perf tests/perf/test_forze_transport_kex_perf.py
"""

from __future__ import annotations

import socket
import ssl
import statistics
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest

from forze.application.contracts.transport import TransportGuard, TransportPolicy, kex_capable
from forze_http.kernel.client import client as client_module
from forze_http.kernel.client.client import HttpClient
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #


class _Tls:
    def version(self) -> str:
        return "TLSv1.3"

    def group(self) -> str:
        return "X25519MLKEM768"


class _Stream:
    def get_extra_info(self, name: str) -> Any:
        return _Tls() if name == "ssl_object" else None


@pytest.mark.perf
@pytest.mark.perf_gate
@pytest.mark.parametrize("observed", [False, True], ids=["off", "on"])
async def test_http_request_benchmark(
    async_benchmark: Any, monkeypatch: pytest.MonkeyPatch, observed: bool
) -> None:
    """Cost of one request, with the per-response observation off and on."""

    monkeypatch.setattr(client_module, "group_readable", lambda: observed)
    stream = _Stream()
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={}, extensions={"network_stream": stream})
    )
    client = HttpClient()
    await client.initialize(
        "https://api.example.com",
        transport=transport,
        transport_guard=TransportGuard(evidence=MagicMock()),
        transport_target="perf:api",
    )

    async def run() -> None:
        await client.request("GET", "/v1/items")

    try:
        await async_benchmark(run)

    finally:
        await client.aclose()


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(Path(tmp_path_factory.mktemp("pki")))


@pytest.fixture
def peer(pki: Pki) -> Iterator[TlsPeer]:
    with TlsPeer(mode="good", pki=pki) as running:
        yield running


@pytest.mark.perf
@pytest.mark.skipif(not kex_capable(), reason="needs Python 3.15 with OpenSSL 3.5")
@pytest.mark.parametrize("group", ["X25519", "X25519MLKEM768"])
def test_tls_handshake_benchmark(benchmark: Any, pki: Pki, peer: TlsPeer, group: str) -> None:
    """Cost of connect, handshake and close on one key-exchange group."""

    context = TransportPolicy(ca_file=pki.ca_file).client_context()
    context.set_groups(group)  # type: ignore[attr-defined, unused-ignore]
    context.minimum_version = ssl.TLSVersion.TLSv1_3

    def handshake() -> None:
        with (
            socket.create_connection(("127.0.0.1", peer.port), timeout=5) as raw,
            context.wrap_socket(raw, server_hostname="localhost"),
        ):
            pass

    benchmark.pedantic(handshake, rounds=300, warmup_rounds=20)
    data = sorted(benchmark.stats.stats.data)
    cuts = statistics.quantiles(data, n=100)
    benchmark.extra_info.update(
        {"p50_ms": cuts[49] * 1000, "p95_ms": cuts[94] * 1000, "p99_ms": cuts[98] * 1000}
    )
    assert peer.negotiated[-1].lower() == group.lower()
