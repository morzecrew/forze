"""The Vault leg over requests and urllib3, admitted before the client is built."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("hvac")

import certifi

from forze.application.contracts.transport import (
    CHAIN_OFF,
    HOSTNAME_OFF,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException, ExceptionKind
from forze_vault.kernel import transport
from forze_vault.kernel.client import VaultClient, VaultConfig
from forze_vault.kernel.client import client as client_module
from tests.support.tls_peer import TlsPeer, make_pki

# ----------------------- #

_CA = certifi.where()
"""A CA bundle that loads, which the policy's CA file must be once it fills ``verify``."""


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)


def _rules(url: str, verify: bool | str = True, *, production: bool = False, **policy: object) -> tuple[str, ...]:
    built = TransportPolicy(**policy)  # type: ignore[arg-type]
    derived = transport.leg(url, verify, policy=built, target="forze_vault:t")

    return TransportGuard(policy=built, production=production).findings(derived)


@pytest.mark.parametrize(
    ("url", "verify", "rules"),
    [
        ("https://vault.example:8200", True, ()),
        ("https://vault.example:8200", "/etc/vault-ca.pem", ()),
        ("https://vault.example:8200", False, (CHAIN_OFF, HOSTNAME_OFF)),
        ("http://vault.example:8200", True, (PLAINTEXT,)),
        ("http://127.0.0.1:8200", True, ()),
    ],
)
def test_facts_and_findings(url: str, verify: bool | str, rules: tuple[str, ...]) -> None:
    assert _rules(url, verify) == rules


def test_a_loopback_plaintext_vault_needs_a_declaration_in_production() -> None:
    assert _rules("http://127.0.0.1:8200", production=True) == (LOCAL_UNDECLARED,)


def test_under_a_tls13_floor_the_leg_s_floor_is_undetermined() -> None:
    assert _rules("https://vault.example:8200", min_tls=TlsFloor.TLS1_3) == (UNDETERMINED,)


def test_the_proxy_environment_carries_a_remote_vault_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.internal:3128")
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.internal:3128")
    policy = TransportPolicy()

    assert transport.leg("https://vault.example", True, policy=policy, target="t:x").proxied
    loopback = transport.leg("http://127.0.0.1:8200", True, policy=policy, target="t:x")
    assert (loopback.proxied, loopback.channel) == (False, "loopback")


async def test_a_refused_client_is_never_built(monkeypatch: pytest.MonkeyPatch) -> None:
    built = MagicMock()
    monkeypatch.setattr(client_module.hvac, "Client", built)
    config = VaultConfig(url="https://vault.example:8200", token="t-31", verify=False)
    client = VaultClient(config=config)
    guard = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

    with pytest.raises(CoreException) as caught:
        await client.initialize(transport_guard=guard)

    assert caught.value.details == {
        "target": "forze_vault:VaultClient",
        "rules": [CHAIN_OFF, HOSTNAME_OFF],
    }
    built.assert_not_called()



async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    built = MagicMock()
    built.return_value.is_authenticated.return_value = True
    monkeypatch.setattr(client_module.hvac, "Client", built)
    config = VaultConfig(
        url="https://vault.example:8200", token="t-31", verify=False, renew_token=False
    )
    client = VaultClient(config=config)
    await client.initialize()
    guard = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

    with pytest.raises(CoreException) as caught:
        await client.initialize(transport_guard=guard, transport_target="forze_vault:v")

    assert caught.value.details == {"target": "forze_vault:v", "rules": [CHAIN_OFF, HOSTNAME_OFF]}
    assert built.call_count == 1


# ....................... #


@pytest.mark.parametrize(
    ("url", "verify", "ca_file", "env", "expected"),
    [
        ("https://vault.example", True, _CA, {}, _CA),
        ("https://vault.example", "/own.pem", "/ca.pem", {}, "/own.pem"),
        ("https://vault.example", False, "/ca.pem", {}, False),
        ("https://vault.example", True, None, {}, True),
        ("https://vault.example", True, "/ca.pem", {"REQUESTS_CA_BUNDLE": "/env.pem"}, True),
        ("https://vault.example", True, "/ca.pem", {"CURL_CA_BUNDLE": "/env.pem"}, True),
        ("https://127.0.0.1:8200", True, _CA, {"REQUESTS_CA_BUNDLE": "/env.pem"}, _CA),
    ],
    ids=["filled", "own-bundle", "off", "no-request", "requests-variable", "curl-variable", "loopback-ignores-variables"],
)
def test_a_policy_ca_fills_only_a_verify_left_true(
    url: str,
    verify: bool | str,
    ca_file: str | None,
    env: dict[str, str],
    expected: bool | str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in ("REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"):
        monkeypatch.delenv(name, raising=False)

    for name, value in env.items():
        monkeypatch.setenv(name, value)

    assert transport.verify_for(url, verify, TransportPolicy(ca_file=ca_file)) == expected


async def test_a_policy_ca_file_that_does_not_load_is_a_configuration_error(tmp_path: Path) -> None:
    guard = TransportGuard(policy=TransportPolicy(ca_file=str(tmp_path / "missing.pem")))
    config = VaultConfig(url="https://127.0.0.1:1", token="t-31", renew_token=False)
    client = VaultClient(config=config)

    with pytest.raises(CoreException) as caught:
        await client.initialize(transport_guard=guard)

    assert caught.value.kind is ExceptionKind.CONFIGURATION


async def test_the_policy_ca_verifies_a_real_peer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"):
        monkeypatch.delenv(name, raising=False)

    pki = make_pki(tmp_path)
    guard = TransportGuard(policy=TransportPolicy(enforce=True, ca_file=pki.ca_file), production=True)

    with TlsPeer(mode="good", pki=pki) as peer:
        client = VaultClient(config=VaultConfig(url=peer.url, token="t-31", renew_token=False))
        await client.initialize(transport_guard=guard)
        await client.close()

    assert b"lookup-self" in bytes(peer.received)
