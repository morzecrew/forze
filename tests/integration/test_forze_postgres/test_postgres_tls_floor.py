"""libpq legs against a real TLS server: verify-full passes, require is reported, a bad peer fails.

The server offers TLS 1.2 at most, so a TLS 1.3 policy floor has something to refuse.
"""

from __future__ import annotations

import secrets
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import psycopg
import pytest
from testcontainers.core.container import DockerContainer

from forze.application.contracts.transport import (
    HOSTNAME_OFF,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.base.exceptions import CoreException
from forze_postgres.kernel import transport
from forze_postgres.kernel.client.client import PostgresClient, PostgresConfig
from tests.support.docker import ensure_docker_available
from tests.support.tls_peer import Pki, make_pki

# ----------------------- #

_START = (
    "cp /certs/good.crt /certs/good.key /var/lib/postgresql/ && "
    "chown postgres /var/lib/postgresql/good.crt /var/lib/postgresql/good.key && "
    "chmod 600 /var/lib/postgresql/good.key && "
    "exec docker-entrypoint.sh postgres -c ssl=on "
    "-c ssl_cert_file=/var/lib/postgresql/good.crt -c ssl_key_file=/var/lib/postgresql/good.key "
    "-c ssl_max_protocol_version=TLSv1.2"
)


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    directory = tmp_path_factory.mktemp("pg-pki")
    directory.chmod(0o755)
    pki = make_pki(directory)
    Path(pki.good[1]).chmod(0o644)  # read by the container's root, then copied and locked

    return pki


@pytest.fixture(scope="module")
def server(pki: Pki) -> Iterator[str]:
    """``host=localhost port=… user=postgres password=… dbname=postgres``, TLS on."""

    ensure_docker_available()
    password = secrets.token_hex(16)  # the throwaway container's own
    container = (
        DockerContainer("postgres:17-alpine")
        .with_env("POSTGRES_PASSWORD", password)
        .with_volume_mapping(str(Path(pki.ca_file).parent), "/certs", "ro")
        .with_exposed_ports(5432)
        .with_kwargs(entrypoint=["sh", "-c"])
        .with_command([_START])
    )

    with container:
        port = container.get_exposed_port(5432)
        dsn = f"host=localhost port={port} user=postgres password={password} dbname=postgres"
        deadline = time.monotonic() + 60

        while True:
            try:
                psycopg.connect(dsn + " sslmode=require", connect_timeout=2).close()
                break

            except psycopg.OperationalError:
                if time.monotonic() > deadline:
                    raise

                time.sleep(0.5)

        yield dsn


def _enforcing(**kwargs: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **kwargs), production=True)


async def _connect(dsn: str, policy: TransportPolicy) -> psycopg.AsyncConnection[Any]:
    return await psycopg.AsyncConnection.connect(transport.apply(dsn, policy), connect_timeout=5)


# ....................... #


async def test_verify_full_with_the_policy_ca_is_admitted_and_encrypted(
    server: str, pki: Pki
) -> None:
    client = PostgresClient()
    await client.initialize(
        f"{server} sslmode=verify-full",
        config=PostgresConfig(min_size=1, max_size=1),
        transport_guard=_enforcing(ca_file=pki.ca_file),
    )

    try:
        row = await client.fetch_one(
            "SELECT ssl, version FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
        )

    finally:
        await client.close()

    assert row == {"ssl": True, "version": "TLSv1.2"}


async def test_require_is_reported_and_still_connects(
    server: str, pki: Pki, monkeypatch: pytest.MonkeyPatch
) -> None:
    spy = MagicMock()
    monkeypatch.setattr(guard_module, "logger", spy)
    client = PostgresClient()
    await client.initialize(
        f"{server} sslmode=require",
        config=PostgresConfig(min_size=1, max_size=1),
        transport_guard=TransportGuard(production=True),
        transport_target="forze_postgres:tls_floor_require",
    )

    try:
        assert await client.fetch_one("SELECT 1 AS one") == {"one": 1}

    finally:
        await client.close()

    rules = {
        call.kwargs["rule"]
        for call in spy.warning.call_args_list
        if call.kwargs["target"] == "forze_postgres:tls_floor_require"
    }
    # Whether libpq verifies the chain under `require` depends on a root certificate file.
    assert rules == {HOSTNAME_OFF, UNDETERMINED}


async def test_require_under_enforce_is_refused_before_a_connection(server: str) -> None:
    with pytest.raises(CoreException) as caught:
        await PostgresClient().initialize(f"{server} sslmode=require", transport_guard=_enforcing())

    assert caught.value.code == TRANSPORT_REFUSED


async def test_a_host_the_certificate_does_not_name_fails_the_handshake(
    server: str, pki: Pki
) -> None:
    dsn = server.replace("host=localhost", "host=127.0.0.2") + " sslmode=verify-full"

    with pytest.raises(psycopg.OperationalError, match="does not match host name"):
        await _connect(dsn, TransportPolicy(ca_file=pki.ca_file))


async def test_an_untrusted_chain_fails_the_handshake(
    server: str, tmp_path: Path
) -> None:
    other = make_pki(tmp_path)

    with pytest.raises(psycopg.OperationalError, match="certificate verify failed"):
        await _connect(f"{server} sslmode=verify-full", TransportPolicy(ca_file=other.ca_file))


async def test_a_tls13_floor_refuses_a_tls12_server(server: str, pki: Pki) -> None:
    policy = TransportPolicy(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

    with pytest.raises(psycopg.OperationalError):
        await _connect(f"{server} sslmode=verify-full", policy)

    connection = await _connect(f"{server} sslmode=verify-full", TransportPolicy(ca_file=pki.ca_file))
    await connection.close()
