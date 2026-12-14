"""DuckDB legs against real TLS peers: what ``httpfs`` sends to a good, a misnamed and an
untrusted peer, and what an enforcing guard refuses before a peer accepts.

The peers run on this machine, so no network is involved beyond installing ``httpfs``.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import suppress
from typing import Any

import duckdb
import pytest
from pydantic import SecretStr

from forze.application.contracts.transport import (
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_duckdb import DuckDbClient, S3Credentials, S3SecretPayload
from forze_duckdb.kernel import transport
from tests.support.tls_peer import Pki, TlsPeer, make_pki

pytestmark = pytest.mark.integration

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_CANARY = "AKIDCANARY7F3D"
_PROXIES = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


@pytest.fixture(scope="module", autouse=True)
def _httpfs_installed() -> None:
    con = duckdb.connect()

    try:
        con.execute("INSTALL httpfs")

    finally:
        con.close()


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name in _PROXIES:
        monkeypatch.delenv(name, raising=False)

    yield


async def _read_from_store(port: int, *, use_ssl: bool, ca_file: str) -> None:
    payload = S3SecretPayload(
        access_key_id=_CANARY,
        secret_access_key=SecretStr("secret-5a90"),
        region="us-east-1",
        endpoint=f"localhost:{port}",
        url_style="path",
        use_ssl=use_ssl,
    )
    store = S3Credentials(name="peer", inline=payload)
    leg = transport.store_leg(payload, target="forze_duckdb:peer", settings=transport.httpfs(None))
    client = DuckDbClient()

    try:
        await client.initialize(
            extensions=("httpfs",),
            install_extensions=False,
            secrets=(store.render(payload),),
            bootstrap_sql=(f"SET GLOBAL ca_cert_file='{ca_file}'", "SET GLOBAL http_retries=0"),
            transport_guard=_ENFORCING,
            transport_target="forze_duckdb:peer",
            transport_legs=(leg,),
        )
        await client.run_query("SELECT * FROM read_csv('s3://bucket/x.csv')")

    finally:
        await client.close()


class TestRealPeers:
    async def test_a_good_peer_receives_the_request(self, pki: Pki) -> None:
        # The peer is no S3: only what reached it matters.
        with TlsPeer(mode="good", pki=pki, body=b"a,b\n1,2\n") as peer, suppress(duckdb.Error):
            await _read_from_store(peer.port, use_ssl=True, ca_file=pki.ca_file)

        assert _CANARY.encode() in bytes(peer.received)

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer, pytest.raises(duckdb.Error, match="SSL"):
            await _read_from_store(peer.port, use_ssl=True, ca_file=pki.ca_file)

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_plaintext_store_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer, pytest.raises(CoreException) as caught:
            await _read_from_store(peer.port, use_ssl=False, ca_file=pki.ca_file)

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0

    async def test_a_plaintext_extension_mirror_is_refused_before_it_accepts(
        self, pki: Pki
    ) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer, pytest.raises(CoreException) as caught:
            await DuckDbClient().initialize(
                extensions=("httpfs",),
                connect_config={"custom_extension_repository": peer.url},
                transport_guard=_ENFORCING,
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
