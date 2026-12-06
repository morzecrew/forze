"""redis-py legs against a real TLS server: a verified leg passes, a reported one connects,
a bad peer fails. The server offers TLS 1.2 only, so a TLS 1.3 floor has something to refuse."""

from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from redis import Redis as SyncRedis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError
from testcontainers.core.container import DockerContainer

from forze.application.contracts.transport import (
    HOSTNAME_OFF,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.base.exceptions import CoreException
from forze_redis.kernel.client import RedisClient
from tests.support.docker import ensure_docker_available
from tests.support.tls_peer import Pki, make_pki

# ----------------------- #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    directory = tmp_path_factory.mktemp("redis-pki")
    directory.chmod(0o755)
    pki = make_pki(directory)
    Path(pki.good[1]).chmod(0o644)

    return pki


@pytest.fixture(scope="module")
def server(pki: Pki) -> Iterator[str]:
    """``localhost:<port>``, TLS 1.2 only, no client certificate asked for."""

    ensure_docker_available()
    container = (
        DockerContainer("valkey/valkey:9.0")
        .with_volume_mapping(str(Path(pki.ca_file).parent), "/certs", "ro")
        .with_exposed_ports(6379)
        .with_command(
            "valkey-server --port 0 --tls-port 6379 --tls-cert-file /certs/good.crt "
            "--tls-key-file /certs/good.key --tls-ca-cert-file /certs/ca.crt "
            "--tls-auth-clients no --tls-protocols TLSv1.2"
        )
    )

    with container:
        address = f"localhost:{container.get_exposed_port(6379)}"
        host, port = address.split(":")
        deadline = time.monotonic() + 60

        while True:
            probe = SyncRedis(host=host, port=int(port), ssl=True, ssl_cert_reqs="none")

            try:
                probe.ping()
                break

            except RedisError:
                if time.monotonic() > deadline:
                    raise

                time.sleep(0.5)

            finally:
                probe.close()

        yield address


async def _ping(url: str, guard: TransportGuard, target: str = "forze_redis:tls_floor") -> None:
    client = RedisClient()
    await client.initialize(url, transport_guard=guard, transport_target=target)
    await client.close()


def _enforcing(ca_file: str, **kwargs: object) -> TransportGuard:
    return TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file=ca_file, **kwargs),  # type: ignore[arg-type]
        production=True,
    )


# ....................... #


async def test_a_verified_leg_with_the_policy_ca_is_admitted(server: str, pki: Pki) -> None:
    await _ping(f"rediss://{server}/0", _enforcing(pki.ca_file))


async def test_hostname_verification_off_is_reported_and_still_connects(
    server: str, pki: Pki, monkeypatch: pytest.MonkeyPatch
) -> None:
    spy = MagicMock()
    monkeypatch.setattr(guard_module, "logger", spy)
    guard = TransportGuard(policy=TransportPolicy(ca_file=pki.ca_file), production=True)

    await _ping(
        f"rediss://{server}/0?ssl_check_hostname=false", guard, target="forze_redis:tls_floor_host"
    )

    rules = {
        call.kwargs["rule"]
        for call in spy.warning.call_args_list
        if call.kwargs["target"] == "forze_redis:tls_floor_host"
    }
    assert rules == {HOSTNAME_OFF}


async def test_it_is_refused_under_enforce_before_a_connection(server: str, pki: Pki) -> None:
    with pytest.raises(CoreException) as caught:
        await _ping(f"rediss://{server}/0?ssl_check_hostname=false", _enforcing(pki.ca_file))

    assert caught.value.code == TRANSPORT_REFUSED


async def test_a_host_the_certificate_does_not_name_fails(server: str, pki: Pki) -> None:
    with pytest.raises(RedisConnectionError, match="not valid for '127.0.0.2'"):
        await _ping(f"rediss://{server.replace('localhost', '127.0.0.2')}/0", _enforcing(pki.ca_file))


async def test_an_untrusted_chain_fails(server: str, tmp_path: Path) -> None:
    other = make_pki(tmp_path)

    with pytest.raises(RedisConnectionError, match="certificate verify failed"):
        await _ping(f"rediss://{server}/0", _enforcing(other.ca_file))


async def test_a_tls13_floor_refuses_a_tls12_server(server: str, pki: Pki) -> None:
    with pytest.raises(RedisConnectionError):
        await _ping(f"rediss://{server}/0", _enforcing(pki.ca_file, min_tls=TlsFloor.TLS1_3))
