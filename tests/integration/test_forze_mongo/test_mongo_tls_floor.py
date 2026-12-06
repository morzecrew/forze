"""pymongo legs against a real TLS server: a verified leg passes, a reported one connects,
a bad peer fails."""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pymongo import MongoClient as SyncMongoClient
from pymongo.errors import PyMongoError
from testcontainers.core.container import DockerContainer

from forze.application.contracts.transport import (
    HOSTNAME_OFF,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.base.exceptions import CoreException
from forze_mongo.kernel.client import MongoClient, MongoConfig
from tests.support.docker import ensure_docker_available
from tests.support.tls_peer import Pki, make_pki

# ----------------------- #

_CONFIG = MongoConfig(
    connect_timeout=timedelta(seconds=3), server_selection_timeout=timedelta(seconds=3)
)


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    directory = tmp_path_factory.mktemp("mongo-pki")
    directory.chmod(0o755)
    pki = make_pki(directory)
    cert, key = pki.good
    combined = directory / "server.pem"
    combined.write_bytes(Path(cert).read_bytes() + Path(key).read_bytes())
    combined.chmod(0o644)

    return pki


@pytest.fixture(scope="module")
def server(pki: Pki) -> Iterator[str]:
    """``localhost:<port>``, TLS required."""

    ensure_docker_available()
    container = (
        DockerContainer("mongo:7.0-jammy")
        .with_volume_mapping(str(Path(pki.ca_file).parent), "/certs", "ro")
        .with_exposed_ports(27017)
        .with_command(
            "mongod --bind_ip_all --tlsMode requireTLS --tlsCertificateKeyFile /certs/server.pem "
            "--tlsCAFile /certs/ca.crt --tlsAllowConnectionsWithoutCertificates"
        )
    )

    with container:
        address = f"localhost:{container.get_exposed_port(27017)}"
        deadline = time.monotonic() + 60

        while True:
            probe: SyncMongoClient[dict[str, object]] = SyncMongoClient(
                f"mongodb://{address}/?tls=true&tlsInsecure=true", serverSelectionTimeoutMS=1000
            )

            try:
                probe.admin.command("ping")
                break

            except PyMongoError:
                if time.monotonic() > deadline:
                    raise

                time.sleep(0.5)

            finally:
                probe.close()

        yield address


async def _ping(uri: str, guard: TransportGuard, target: str = "forze_mongo:tls_floor") -> None:
    client = MongoClient()
    await client.initialize(
        uri, db_name="app", config=_CONFIG, transport_guard=guard, transport_target=target
    )

    try:
        db = await client.db()
        await db.command("ping")

    finally:
        await client.close()


def _enforcing(pki: Pki) -> TransportGuard:
    return TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file=pki.ca_file), production=True
    )


# ....................... #


async def test_a_verified_leg_with_the_policy_ca_is_admitted(server: str, pki: Pki) -> None:
    await _ping(f"mongodb://{server}/?tls=true", _enforcing(pki))


async def test_hostname_verification_off_is_reported_and_still_connects(
    server: str, pki: Pki, monkeypatch: pytest.MonkeyPatch
) -> None:
    spy = MagicMock()
    monkeypatch.setattr(guard_module, "logger", spy)
    guard = TransportGuard(policy=TransportPolicy(ca_file=pki.ca_file), production=True)

    await _ping(
        f"mongodb://{server}/?tls=true&tlsAllowInvalidHostnames=true",
        guard,
        target="forze_mongo:tls_floor_hostname",
    )

    rules = {
        call.kwargs["rule"]
        for call in spy.warning.call_args_list
        if call.kwargs["target"] == "forze_mongo:tls_floor_hostname"
    }
    assert rules == {HOSTNAME_OFF}


async def test_it_is_refused_under_enforce_before_a_connection(server: str, pki: Pki) -> None:
    with pytest.raises(CoreException) as caught:
        await _ping(f"mongodb://{server}/?tls=true&tlsAllowInvalidHostnames=true", _enforcing(pki))

    assert caught.value.code == TRANSPORT_REFUSED


async def test_a_host_the_certificate_does_not_name_fails(server: str, pki: Pki) -> None:
    with pytest.raises(PyMongoError, match="not valid for '127.0.0.2'"):
        await _ping(f"mongodb://{server.replace('localhost', '127.0.0.2')}/?tls=true", _enforcing(pki))


async def test_an_untrusted_chain_fails(server: str, tmp_path: Path) -> None:
    other = make_pki(tmp_path)

    with pytest.raises(PyMongoError, match="certificate verify failed"):
        await _ping(f"mongodb://{server}/?tls=true", _enforcing(other))
