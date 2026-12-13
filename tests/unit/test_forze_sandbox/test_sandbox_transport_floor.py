"""The container daemon's leg: the facts read from its endpoint, and where it is admitted."""

from __future__ import annotations

import ssl
from datetime import timedelta
from typing import Any

import pytest

from forze.application.contracts.sandbox import SandboxRequest, SandboxSpec
from forze.application.contracts.storage import StorageSpec
from forze.application.contracts.transport import (
    FLOOR_BELOW,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    LocalLeg,
    TlsFloor,
    TransportGuard,
    TransportGuardDepKey,
    TransportPolicy,
)
from forze.application.execution import Deps
from forze.base.exceptions import CoreException
from forze.testing import context_from_modules
from forze_mock import MockDepsModule, MockState
from forze_sandbox.container import ContainerSandbox, ContainerSandboxConfig
from forze_sandbox.container.kernel.client import ContainerEngine, leg
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

pytestmark = pytest.mark.unit

_TARGET = "forze_sandbox:ContainerEngine"
_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)


def _facts(docker_host: str) -> tuple[Any, ...]:
    derived = leg(docker_host, target=_TARGET)

    return (
        derived.host,
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
        derived.port,
        derived.proxied,
        derived.accepts_context,
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("docker_host", "facts", "rules"),
        [
            (
                "unix:///var/run/docker.sock",
                ("/var/run/docker.sock", "unix", False, None, None, None, None, False, False),
                (LOCAL_UNDECLARED,),
            ),
            (
                "tcp://127.0.0.1:2375",
                ("127.0.0.1", "loopback", False, None, None, None, 2375, False, False),
                (LOCAL_UNDECLARED,),
            ),
            (
                "tcp://10.0.0.5:2375",
                ("10.0.0.5", "tcp", False, None, None, None, 2375, False, False),
                (PLAINTEXT,),
            ),
            (
                "http://[::1]",
                ("::1", "loopback", False, None, None, None, 2375, False, False),
                (LOCAL_UNDECLARED,),
            ),
            (
                "tcp://10.0.0.5:99999",
                ("10.0.0.5", "tcp", False, None, None, None, None, False, False),
                (PLAINTEXT,),
            ),
            (
                "https://dockerd.example:2376",
                ("dockerd.example", "tcp", True, True, True, TlsFloor.TLS1_2, 2376, False, False),
                (),
            ),
            (
                "https://user:secret-9b@dockerd.example/",
                ("dockerd.example", "tcp", True, True, True, TlsFloor.TLS1_2, 443, False, False),
                (),
            ),
        ],
        ids=[
            "unix",
            "tcp-loopback",
            "tcp-remote",
            "http-ipv6",
            "port-out-of-range",
            "https",
            "https-userinfo",
        ],
    )
    def test_facts_and_findings(
        self, docker_host: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(docker_host) == facts
        derived = leg(docker_host, target=_TARGET)
        assert TransportGuard(production=True).findings(derived) == rules
        assert "secret-9b" not in repr(derived)

    def test_a_declared_socket_meets_the_floor(self) -> None:
        local = LocalLeg(
            target=_TARGET,
            channel="unix",
            reachable_by="the worker's own user",
            attested_by="the daemon the host runs",
        )
        guard = TransportGuard(policy=TransportPolicy(local=(local,)), production=True)

        assert guard.findings(leg("unix:///var/run/docker.sock", target=_TARGET)) == ()

    def test_a_tls13_floor_is_below_the_daemon_client_s(self) -> None:
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))
        derived = leg("https://dockerd.example", target=_TARGET)

        assert not derived.policy_context
        assert guard.findings(derived) == (FLOOR_BELOW,)


class TestWhereItIsAdmitted:
    def test_a_remote_cleartext_daemon_keeps_its_own_refusal(self) -> None:
        with pytest.raises(CoreException) as caught:
            ContainerEngine("tcp://10.0.0.5:2375", timeout=1.0, transport_guard=_ENFORCING)

        assert caught.value.code == "sandbox_container_endpoint_cleartext"

    async def test_a_run_judges_the_daemon_under_the_scope_s_guard(self) -> None:
        sandbox = ContainerSandbox(
            spec=SandboxSpec(name="jobs", provenance="untrusted"),
            config=ContainerSandboxConfig(
                provenance="untrusted",
                image="python:3.12-slim",
                wall_clock_ceiling=timedelta(seconds=10),
                max_output_bytes=64 * 1024,
                storage=StorageSpec(name="sandbox_files"),
                docker_host="unix:///nonexistent/docker.sock",
            ),
            ctx=context_from_modules(
                MockDepsModule(state=MockState()),
                lambda: Deps.plain({TransportGuardDepKey: _ENFORCING}),
            ),
        )

        with pytest.raises(CoreException) as caught:
            await sandbox.run(SandboxRequest(command=("true",)))

        assert caught.value.details == {"target": _TARGET, "rules": [LOCAL_UNDECLARED]}


# ....................... #


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


class TestRealPeers:
    """The client's default anchors read ``SSL_CERT_FILE``, which stands in for them here."""

    async def _inspect(self, monkeypatch: pytest.MonkeyPatch, pki: Pki, docker_host: str) -> None:
        monkeypatch.setenv("SSL_CERT_FILE", pki.ca_file)
        engine = ContainerEngine(docker_host, timeout=3.0, transport_guard=_ENFORCING)

        try:
            await engine.inspect("canary-5e0c")

        finally:
            await engine.aclose()

    async def test_a_good_peer_receives_the_request(
        self, monkeypatch: pytest.MonkeyPatch, pki: Pki
    ) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            await self._inspect(monkeypatch, pki, peer.url)

        assert b"GET /containers/canary-5e0c/json " in bytes(peer.received)

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(
        self, monkeypatch: pytest.MonkeyPatch, pki: Pki, mode: Any
    ) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(CoreException):
                await self._inspect(monkeypatch, pki, peer.url)

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_the_standard_input_dial_verifies_too(
        self, monkeypatch: pytest.MonkeyPatch, pki: Pki, mode: Any
    ) -> None:
        monkeypatch.setenv("SSL_CERT_FILE", pki.ca_file)

        with TlsPeer(mode=mode, pki=pki) as peer:
            engine = ContainerEngine(peer.url, timeout=3.0, transport_guard=_ENFORCING)

            try:
                with pytest.raises(ssl.SSLCertVerificationError):
                    await engine.attach_stdin("canary-5e0c", b"canary-stdin")

            finally:
                await engine.aclose()

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_plaintext_peer_is_refused_before_it_accepts(
        self, monkeypatch: pytest.MonkeyPatch, pki: Pki
    ) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await self._inspect(monkeypatch, pki, f"tcp://localhost:{peer.port}")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["rules"] == [LOCAL_UNDECLARED]
        assert peer.accepts == 0
