"""Strict key exchange: a leg a crypto policy enforces a transport requirement on, where the guard
refuses, runs on a context held to the requirement's hybrid groups and is admitted only on a
handshake of that context. The handshake classes need a runtime that restricts groups (Python
3.15 with OpenSSL 3.5) and are skipped on any other; the rest run everywhere."""

from __future__ import annotations

import socket
import ssl
import threading
import time
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    PQ_STANDARD,
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    KeyRef,
    StaticKeyDirectory,
    SuiteId,
    assess,
)
from forze.application.contracts.transport import (
    KEX_UNMET,
    TRANSPORT_REFUSED,
    LocalLeg,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
    building_tenant_client,
    kex_capable,
)
from forze.application.contracts.transport import guard as guard_module
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze.application.execution import (
    CryptoDepsModule,
    Exempt,
    ProductionPosture,
    build_runtime,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze_http.kernel.client import transport as http_transport_module
from forze_http.kernel.client.client import HttpClient
from forze_kms.local import LocalKeyManagement
from tests.support.tls_peer import Pki, TlsPeer, make_pki, wait_for_probes

# ----------------------- #

needs_groups = pytest.mark.skipif(
    not kex_capable(), reason="restricting TLS groups needs Python 3.15 with OpenSSL 3.5"
)

CANARY = b"canary-credential-3c7d"


def _strict(
    *suites: str,
    prefix: str | None = None,
    ca_file: str | None = None,
    mode: Any = "enforce",
    probe_timeout: float = 5.0,
    ttl: timedelta = timedelta(minutes=15),
    **guard: Any,
) -> tuple[TransportGuard, InMemoryCryptoEvidenceLedger]:
    """A guard that refuses in production, with a crypto policy holding the transport targets
    *prefix* selects to *suites* (``x25519mlkem768`` by default)."""

    ledger = InMemoryCryptoEvidenceLedger()
    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        component_prefix=prefix,
        permitted_suites=frozenset(SuiteId(suite) for suite in suites or ("x25519mlkem768",)),
    )
    evidence = TransportEvidence(
        ledger=ledger,
        policy=CryptoPolicy(name="app/1", requirements=(kex,), mode=mode, evidence_ttl=ttl),
        probe_timeout=probe_timeout,
    )
    guard.setdefault("production", True)

    return TransportGuard(
        policy=TransportPolicy(enforce=guard.pop("enforce", True), ca_file=ca_file),
        evidence=evidence,
        **guard,
    ), ledger


def _leg(port: int | None, **facts: Any) -> TransportLeg:
    return TransportLeg(
        **{
            "target": f"test_pkg:{uuid4().hex[:8]}",
            "kind": "database",
            "host": "localhost",
            "port": port,
            "channel": "tcp",
            "encrypted": True,
            "verifies_chain": True,
            "verifies_hostname": True,
            "min_tls": TlsFloor.TLS1_3,
            "stack": "python-ssl",
            "policy_context": True,
            "accepts_context": True,
            **facts,
        }
    )


def _status(guard: TransportGuard, ledger: InMemoryCryptoEvidenceLedger, target: str) -> Any:
    record = ledger.current(target, CryptoPurpose.TRANSPORT)
    assert record is not None and guard.evidence is not None
    assessment = assess(guard.evidence.policy, (record,), now=record.observed_at)
    (finding,) = [finding for finding in assessment.findings if finding.component == target]

    return finding.status, record


def _refused(caught: pytest.ExceptionInfo[CoreException], target: str) -> None:
    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details == {"target": target, "rules": [KEX_UNMET]}


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


@pytest.fixture
def capable(monkeypatch: pytest.MonkeyPatch) -> None:
    """A runtime that holds contexts to groups, for checks that build none."""

    monkeypatch.setattr(guard_module, "kex_capable", lambda: True)


@pytest.fixture
def incapable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(guard_module, "kex_capable", lambda: False)


# ....................... #


class TestTheGate:
    """A strict requirement takes effect only where the guard refuses."""

    @pytest.mark.usefixtures("capable")
    def test_a_strict_leg_s_policy_is_held_to_its_groups_and_tls13(self) -> None:
        guard, _ = _strict("x25519mlkem768", "secp384r1mlkem1024")
        policy = guard.policy_for("test_pkg:db")

        assert policy.kex_groups == ("x25519mlkem768", "secp384r1mlkem1024")
        assert policy.min_tls is TlsFloor.TLS1_3
        assert policy.asks_for_context

    @pytest.mark.usefixtures("capable")
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"production": False},
            {"enforce": False},
            {"exempt": frozenset({"test_pkg:db"})},
            {"mode": "report"},
            {"prefix": "forze_http:"},
        ],
        ids=["not-production", "not-enforcing", "exempt", "report-mode", "not-selected"],
    )
    def test_anywhere_else_the_guard_s_own_policy_builds_the_context(
        self, kwargs: dict[str, Any]
    ) -> None:
        guard, _ = _strict(**kwargs)

        assert guard.policy_for("test_pkg:db") is guard.policy

    def test_without_evidence_nothing_is_strict(self) -> None:
        guard = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

        assert guard.policy_for("test_pkg:db") is guard.policy

    def test_report_mode_admits_a_leg_with_no_context(self) -> None:
        guard, _ = _strict(production=False)

        guard.admit(_leg(443))


class TestARefusal:
    """A strict leg no handshake can vouch for is refused, naming the target and the rule."""

    def test_a_leg_without_a_context_forze_built(self) -> None:
        guard, ledger = _strict()
        leg = _leg(443)

        with pytest.raises(CoreException) as caught:
            guard.admit(leg)

        _refused(caught, leg.target)
        status, record = _status(guard, ledger, leg.target)
        assert status == "unknown"
        assert record.limitations == {"not_enforced"}

    def test_a_context_not_held_to_any_group_list(self) -> None:
        guard, _ = _strict()
        leg = _leg(443)

        with pytest.raises(CoreException) as caught:
            guard.admit(leg, context=ssl.create_default_context())

        _refused(caught, leg.target)

    @pytest.mark.parametrize(
        ("facts", "route"),
        [
            ({"proxied": True}, "proxied"),
            ({"stack": "botocore", "accepts_context": False}, None),
        ],
        ids=["proxied", "own-tls-stack"],
    )
    def test_a_leg_forze_cannot_observe(self, facts: dict[str, Any], route: str | None) -> None:
        guard, ledger = _strict()
        leg = _leg(443, **facts)

        with pytest.raises(CoreException) as caught:
            guard.admit(leg, context=ssl.create_default_context())

        _refused(caught, leg.target)
        _, record = _status(guard, ledger, leg.target)
        assert record.limitations == {"unobservable"}
        assert record.parameters.get("route") == route

    def test_a_declared_local_leg(self) -> None:
        declared = LocalLeg(
            target="test_pkg:db",
            channel="unix",
            reachable_by="the app's own pod",
            attested_by="a pooler held to hybrid groups upstream",
        )
        guard, _ = _strict()
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True, local=(declared,)),
            production=True,
            evidence=guard.evidence,
        )
        leg = _leg(
            None,
            target="test_pkg:db",
            host="/run/pooler/.s.PGSQL.6432",
            channel="unix",
            encrypted=False,
            verifies_chain=None,
            verifies_hostname=None,
            min_tls=None,
            policy_context=False,
        )

        with pytest.raises(CoreException) as caught:
            guard.admit(leg)

        _refused(caught, "test_pkg:db")

    def test_an_origin_past_the_target_s_cap_is_refused_and_says_so(self) -> None:
        guard, ledger = _strict()
        target = "test_pkg:many"

        for port in range(1, MAX_ORIGINS + 2):
            with pytest.raises(CoreException):
                guard.admit(_leg(port, target=target))

        _, record = _status(guard, ledger, target)
        assert record.limitations == {"not_enforced", "not_verified"}

    def test_an_exempt_target_is_admitted(self) -> None:
        guard, _ = _strict(exempt=frozenset({"test_pkg:db"}))

        guard.admit(_leg(443, target="test_pkg:db"))

    @pytest.mark.usefixtures("incapable")
    def test_an_incapable_runtime_builds_the_policy_s_own_context_which_is_refused(self) -> None:
        guard, _ = _strict()
        leg = _leg(443)
        policy = guard.policy_for(leg.target)

        assert policy is guard.policy

        with pytest.raises(CoreException) as caught:
            guard.admit(leg, context=policy.client_context())

        _refused(caught, leg.target)


class TestATenantPool:
    """The pool admits before the tenant's client exists; the client's own admission, on its own
    context, settles the pool's source."""

    def test_the_pool_s_admission_waits_for_the_client_s(self) -> None:
        guard, _ = _strict()
        leg = _leg(443)
        source = object()

        guard.admit(leg, tenant=source)

        # The client never admitted its leg on a context of its own: the pool's check refuses.
        with pytest.raises(CoreException) as caught:
            guard.admit(leg, tenant=source)

        _refused(caught, leg.target)

    def test_a_client_built_without_a_context_settles_it_as_refused(self) -> None:
        guard, _ = _strict()
        leg = _leg(443)
        source = object()
        guard.admit(leg, tenant=source)

        with building_tenant_client(source), pytest.raises(CoreException) as caught:
            guard.admit(leg)

        _refused(caught, leg.target)

    def test_a_client_outside_the_tenant_s_build_is_judged_on_its_own(self) -> None:
        guard, _ = _strict()
        leg = _leg(443)
        guard.admit(leg, tenant=object())

        # Under the pool's target, but no tenant's build: a client of its own, or a built
        # tenant client's later destination, brings no context forze built.
        with pytest.raises(CoreException) as caught:
            guard.admit(leg)

        _refused(caught, leg.target)


class TestStartup:
    """Strict key exchange on a runtime that cannot hold a context to groups is refused once, at
    startup, naming the runtime."""

    def _runtime(self, *, mode: Any = "enforce", enforce: bool = True, env: str = "prod") -> Any:
        kex = CryptoRequirement(
            id="transport.kex",
            purpose=CryptoPurpose.TRANSPORT,
            permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
        )

        class _Settings(BaseModel):
            env: str = "prod"

        return build_runtime(
            CryptoDepsModule(
                kms=LocalKeyManagement(keys={"k": b"M" * 32}),
                directory=StaticKeyDirectory(KeyRef(key_id="k")),
                required_crypto=CryptoPolicy(name="app/1", requirements=(kex,), mode=mode),
            ),
            posture=ProductionPosture(
                settings=_Settings(env=env),
                environment="env",
                non_production=frozenset({"dev"}),
                transport=TransportPolicy(enforce=enforce),
                # Nothing has connected when the registry freezes, so nothing reports yet.
                exempt=(Exempt(target="crypto:transport.kex", reason="judged per leg"),),
            ),
        )

    @pytest.mark.usefixtures("incapable")
    def test_an_incapable_runtime_is_refused(self) -> None:
        with pytest.raises(CoreException) as caught:
            self._runtime()

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["rules"] == [KEX_UNMET]  # type: ignore[index]
        assert caught.value.details["runtime"]  # type: ignore[index]
        assert "Python 3.15" in str(caught.value)

    @pytest.mark.usefixtures("incapable")
    @pytest.mark.parametrize(
        "kwargs",
        [{"mode": "report"}, {"enforce": False}, {"env": "dev"}],
        ids=["report-mode", "not-enforcing", "not-production"],
    )
    def test_anywhere_else_it_boots(self, kwargs: dict[str, Any]) -> None:
        self._runtime(**kwargs)

    @needs_groups
    def test_a_capable_runtime_boots(self) -> None:
        self._runtime()


# ....................... #


@needs_groups
class TestTheHandshake:
    """A strict leg is admitted on a handshake of the context its driver runs on, held to its
    groups, before it writes a byte."""

    def _admit(
        self, guard: TransportGuard, peer: TlsPeer, *, groups: tuple[str, ...] | None = None
    ) -> tuple[TransportLeg, ssl.SSLContext]:
        leg = _leg(peer.port)
        policy = guard.policy_for(leg.target)
        context = policy.client_context(groups=groups)
        guard.admit(leg, context=context)

        return leg, context

    async def test_a_hybrid_peer_passes_and_the_driver_runs_on_that_context(self, pki: Pki) -> None:
        guard, ledger = _strict(ca_file=pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg, context = self._admit(guard, peer)
            assert peer.received == b""

            async with httpx.AsyncClient(verify=context) as client:
                response = await client.post(peer.url, content=CANARY)

        assert response.status_code == 200
        assert CANARY in peer.received
        assert peer.negotiated == ["X25519MLKEM768", "X25519MLKEM768"]
        assert context.minimum_version is ssl.TLSVersion.TLSv1_3
        assert context.options & ssl.OP_NO_TICKET
        status, record = _status(guard, ledger, leg.target)
        assert status == "pass"
        assert record.negotiated_suite == "x25519mlkem768"
        assert record.limitations == frozenset()

    @pytest.mark.parametrize(
        ("mode", "groups"),
        [("good", "X25519"), ("tls12", None), ("wrong_hostname", None), ("untrusted", None)],
        ids=["classical", "tls12", "wrong-hostname", "untrusted"],
    )
    def test_any_other_peer_is_refused_before_a_byte(
        self, pki: Pki, mode: Any, groups: str | None
    ) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)

        with (
            TlsPeer(mode=mode, pki=pki, groups=groups) as peer,
            pytest.raises(CoreException) as caught,
        ):
            self._admit(guard, peer)

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.received == b""
        assert peer.negotiated == []

    def test_a_group_the_peer_does_not_accept_is_refused(self, pki: Pki) -> None:
        guard, _ = _strict("secp384r1mlkem1024", ca_file=pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer, pytest.raises(CoreException):
            self._admit(guard, peer)

        assert peer.negotiated == []

    def test_the_standard_preset_s_requirement_passes_a_hybrid_peer(self, pki: Pki) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True, ca_file=pki.ca_file),
            production=True,
            evidence=TransportEvidence(ledger=ledger, policy=PQ_STANDARD),
        )

        with TlsPeer(mode="good", pki=pki) as peer:
            leg, _ = self._admit(guard, peer)

        record = ledger.current(leg.target, CryptoPurpose.TRANSPORT)
        assert record is not None
        findings = assess(PQ_STANDARD, (record,), now=record.observed_at).findings
        assert [f.status for f in findings if f.component == leg.target] == ["pass"]

    def test_of_two_permitted_groups_the_shared_one_passes(self, pki: Pki) -> None:
        guard, ledger = _strict("x25519mlkem768", "secp384r1mlkem1024", ca_file=pki.ca_file)

        with TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as peer:
            leg, _ = self._admit(guard, peer)

        status, record = _status(guard, ledger, leg.target)
        assert status == "pass"
        assert record.negotiated_suite == "secp384r1mlkem1024"

    def test_a_context_held_to_another_requirement_s_list_is_refused(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer, pytest.raises(CoreException):
            self._admit(guard, peer, groups=("secp384r1mlkem1024",))

        assert peer.accepts == 0

    def test_a_held_context_whose_verification_was_turned_off_is_refused(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)

        with TlsPeer(mode="untrusted", pki=pki) as peer:
            leg = _leg(peer.port)
            context = guard.policy_for(leg.target).client_context()
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE

            with pytest.raises(CoreException) as caught:
                guard.admit(leg, context=context)

        _refused(caught, leg.target)
        assert peer.accepts == 0

    def test_the_same_context_is_not_probed_again_while_its_pass_holds(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg, context = self._admit(guard, peer)
            guard.admit(leg, context=context)

        assert peer.accepts == 1

    def test_a_pass_admits_no_client_without_a_context_of_its_own(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg, _ = self._admit(guard, peer)

            with pytest.raises(CoreException) as caught:
                guard.admit(leg)

        _refused(caught, leg.target)

    def test_a_built_tenant_client_is_admitted_again_on_its_own_pass(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)
        source = object()

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(peer.port)
            guard.admit(leg, tenant=source)
            context = guard.policy_for(leg.target).client_context()

            with building_tenant_client(source):
                guard.admit(leg, context=context)

            # After the build, as for a consumer the tenant's client opens later.
            guard.admit(leg, context=context)

        assert peer.accepts == 1

    def test_a_new_context_is_probed_on_its_own(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg, _ = self._admit(guard, peer)
            guard.admit(leg, context=guard.policy_for(leg.target).client_context())

        assert peer.accepts == 2


@needs_groups
class TestRenewal:
    """A strict leg keeps its pass by its own re-probe, and a lapsed pass is probed again."""

    def test_the_re_probe_renews_a_deployment_leg_on_its_own_context(self, pki: Pki) -> None:
        guard, ledger = _strict(ca_file=pki.ca_file, ttl=timedelta(seconds=2))
        assert guard.evidence is not None

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(peer.port)
            context = guard.policy_for(leg.target).client_context()
            guard.admit(leg, context=context)
            time.sleep(1.1)
            guard.evidence.reprobe_due()
            wait_for_probes(guard.evidence)
            time.sleep(1)
            guard.admit(leg, context=context)

        assert peer.accepts == 2
        assert _status(guard, ledger, leg.target)[0] == "pass"

    def test_a_lapsed_pass_is_probed_again_before_the_next_client(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file, ttl=timedelta(seconds=1))

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(peer.port)
            context = guard.policy_for(leg.target).client_context()
            guard.admit(leg, context=context)
            time.sleep(1.1)
            guard.admit(leg, context=context)

        assert peer.accepts == 2

    def test_a_tenant_s_client_that_starts_past_its_pass_is_confirmed_on_a_new_probe(
        self, pki: Pki
    ) -> None:
        guard, _ = _strict(ca_file=pki.ca_file, ttl=timedelta(seconds=1))
        source = object()

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(peer.port)
            guard.admit(leg, tenant=source)
            context = guard.policy_for(leg.target).client_context()

            with building_tenant_client(source):
                guard.admit(leg, context=context)

            # The client's start outlasts the pass before the pool confirms it.
            time.sleep(1.1)
            guard.admit(leg, tenant=source)

        assert peer.accepts == 2


@needs_groups
class TestTheBound:
    """A strict admission waits for its probe no longer than the probe timeout."""

    def test_an_origin_past_the_target_s_cap_is_refused_unprobed(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)
        target = "test_pkg:many"

        for port in range(1, MAX_ORIGINS + 1):
            with pytest.raises(CoreException):
                guard.admit(_leg(port, target=target))

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(peer.port, target=target)

            with pytest.raises(CoreException) as caught:
                guard.admit(leg, context=guard.policy_for(target).client_context())

        _refused(caught, target)
        assert peer.accepts == 0

    @pytest.fixture
    def silent(self) -> Iterator[int]:
        """A port that accepts TCP and never answers a handshake."""

        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(8)

            yield listener.getsockname()[1]

    def test_a_peer_that_never_answers(self, silent: int) -> None:
        guard, _ = _strict(probe_timeout=0.5)
        leg = _leg(silent, host="127.0.0.1")
        started = time.monotonic()

        with pytest.raises(CoreException):
            guard.admit(leg, context=guard.policy_for(leg.target).client_context())

        assert time.monotonic() - started < 2

    def test_a_slow_name_lookup(self, pki: Pki, monkeypatch: pytest.MonkeyPatch) -> None:
        guard, _ = _strict(ca_file=pki.ca_file, probe_timeout=0.5)
        lookup = socket.getaddrinfo

        def slow(*args: Any, **kwargs: Any) -> Any:
            time.sleep(3)
            return lookup(*args, **kwargs)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(peer.port)
            context = guard.policy_for(leg.target).client_context()
            monkeypatch.setattr(socket, "getaddrinfo", slow)
            started = time.monotonic()

            with pytest.raises(CoreException):
                guard.admit(leg, context=context)

            assert time.monotonic() - started < 2

    def test_admissions_to_an_origin_whose_lookup_stalls_leave_one_probe_running(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        guard, _ = _strict(ca_file=pki.ca_file, probe_timeout=0.3)
        lookup = socket.getaddrinfo
        stalled = threading.Event()

        def stall(*args: Any, **kwargs: Any) -> Any:
            stalled.wait(10)
            return lookup(*args, **kwargs)

        def running() -> int:
            return sum(each.name.startswith("transport-probe:") for each in threading.enumerate())

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(peer.port)
            context = guard.policy_for(leg.target).client_context()
            before = running()
            monkeypatch.setattr(socket, "getaddrinfo", stall)

            try:
                for _ in range(4):
                    started = time.monotonic()

                    # Each waits on the probe in flight within its own bound, and is refused
                    # as a timeout is.
                    with pytest.raises(CoreException) as caught:
                        guard.admit(leg, context=context)

                    _refused(caught, leg.target)
                    assert time.monotonic() - started < 1

                assert running() - before == 1

            finally:
                stalled.set()

        assert peer.received == b""


@needs_groups
class TestAnHttpClient:
    """An httpx client a strict guard opens runs on the context its admission probed."""

    async def test_it_requests_over_a_hybrid_group_and_its_connections_keep_the_pass(
        self, pki: Pki
    ) -> None:
        guard, ledger = _strict(ca_file=pki.ca_file)
        client = HttpClient()

        with TlsPeer(mode="good", pki=pki) as peer:
            await client.initialize(
                peer.url, transport_guard=guard, transport_target="forze_http:a"
            )

            try:
                await client.request("POST", "/", data={"k": CANARY.decode()})

            finally:
                await client.close()

        assert CANARY in peer.received
        assert peer.negotiated == ["X25519MLKEM768", "X25519MLKEM768"]
        assert _status(guard, ledger, "forze_http:a")[0] == "pass"

    async def test_a_classical_peer_is_refused_before_it_opens(self, pki: Pki) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki, groups="X25519") as peer,
            pytest.raises(CoreException) as caught,
        ):
            await client.initialize(
                peer.url, transport_guard=guard, transport_target="forze_http:a"
            )

        _refused(caught, "forze_http:a")
        assert client.in_flight_requests() is None
        assert peer.received == b""

    async def test_a_service_held_to_another_list_runs_on_a_client_of_its_own(
        self, pki: Pki
    ) -> None:
        guard, ledger = _two_lists(pki)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(ledger_peer.url, target="http_service:ledger")

            try:
                await client.request("GET", "/")
                await client.request("GET", f"{ledger_peer.url}/entries")

            finally:
                await client.close()

        assert api.negotiated == ["X25519MLKEM768", "X25519MLKEM768"]
        assert ledger_peer.negotiated == ["SecP384r1MLKEM1024", "SecP384r1MLKEM1024"]
        assert _status(guard, ledger, "http_service:ledger")[0] == "pass"

    async def test_a_service_a_new_guard_brings_gets_the_client_its_list_needs(
        self, pki: Pki
    ) -> None:
        guard, _ = _two_lists(pki)
        runtime, ledger = _two_lists(pki)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
            TlsPeer(mode="tls12", pki=pki) as legacy,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            # Each with a guard the open client does not hold, as a runtime started after it.
            client.admit_service(
                ledger_peer.url, target="http_service:ledger", transport_guard=runtime
            )
            client.admit_service(legacy.url, target="http_service:legacy", transport_guard=runtime)

            try:
                await client.request("GET", f"{ledger_peer.url}/entries")
                await client.request("GET", f"{legacy.url}/entries")

            finally:
                await client.close()

        assert ledger_peer.negotiated == ["SecP384r1MLKEM1024", "SecP384r1MLKEM1024"]
        assert legacy.received.count(b"GET /") == 1
        assert _status(runtime, ledger, "http_service:ledger")[0] == "pass"

    async def test_a_service_a_new_guard_brings_is_admitted_on_that_guard_s_context(
        self, pki: Pki
    ) -> None:
        guard, _ = _strict("x25519mlkem768", ca_file=pki.ca_file)
        runtime, ledger = _two_lists(pki)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(
                ledger_peer.url, target="http_service:ledger", transport_guard=runtime
            )

            try:
                await client.request("GET", f"{ledger_peer.url}/entries")

            finally:
                await client.close()

        assert ledger_peer.negotiated == ["SecP384r1MLKEM1024", "SecP384r1MLKEM1024"]
        assert _status(runtime, ledger, "http_service:ledger")[0] == "pass"

    async def test_a_service_declared_before_it_opens_gets_its_own_client_too(
        self, pki: Pki
    ) -> None:
        guard, _ = _two_lists(pki)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
        ):
            client.admit_service(ledger_peer.url, target="http_service:ledger")
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")

            try:
                # A runtime entered again admits the service on its own client's context.
                client.admit_service(ledger_peer.url, target="http_service:ledger")
                await client.request("GET", f"{ledger_peer.url}/entries")

            finally:
                await client.close()

        # One probe, then the request: the second admission rode the first one's pass.
        assert ledger_peer.negotiated == ["SecP384r1MLKEM1024", "SecP384r1MLKEM1024"]

    async def test_a_redirect_onto_that_service_from_the_shared_client_is_refused(
        self, pki: Pki
    ) -> None:
        guard, _ = _two_lists(pki)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(ledger_peer.url, target="http_service:ledger")
            # What httpx runs before following a redirect, on the client that follows it.
            (judge,) = client._require_client().event_hooks["request"]

            try:
                with pytest.raises(CoreException) as caught:
                    await judge(httpx.Request("GET", f"{ledger_peer.url}/entries"))

            finally:
                await client.close()

        _refused(caught, "http_service:ledger")
        assert ledger_peer.received == b""

    async def test_a_client_that_fails_to_close_leaves_none_of_the_others_open(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        guard, _ = _two_lists(pki)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(ledger_peer.url, target="http_service:ledger")

        shared = client._require_client()
        close = httpx.AsyncClient.aclose

        async def failing(self: httpx.AsyncClient) -> None:
            await close(self)

            if self is not shared:
                raise RuntimeError("lane close failed")

        monkeypatch.setattr(httpx.AsyncClient, "aclose", failing)

        with pytest.raises(CoreException) as caught:
            await client.close()

        assert isinstance(caught.value.__cause__, RuntimeError)
        assert shared.is_closed
        assert client.in_flight_requests() is None

    async def test_services_held_to_one_list_share_one_client(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        guard, ledger = _two_lists(pki)
        client = HttpClient()
        built: list[httpx.AsyncClient] = []
        build = httpx.AsyncClient.__init__

        def spy(self: httpx.AsyncClient, *args: Any, **kwargs: Any) -> None:
            built.append(self)
            build(self, *args, **kwargs)

        monkeypatch.setattr(httpx.AsyncClient, "__init__", spy)

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
        ):
            client.admit_service(f"{ledger_peer.url}/a", target="http_service:ledger-a")
            client.admit_service(f"{ledger_peer.url}/b", target="http_service:ledger-b")
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(f"{ledger_peer.url}/c", target="http_service:ledger-c")

            try:
                for name in "abc":
                    await client.request("GET", f"{ledger_peer.url}/{name}/entries")

            finally:
                await client.close()

        # The shared client and one for the list the three services are held to.
        assert len(built) == 2
        assert set(ledger_peer.negotiated) == {"SecP384r1MLKEM1024"}
        assert all(_status(guard, ledger, f"http_service:ledger-{n}")[0] == "pass" for n in "abc")

    async def test_services_held_to_no_list_share_one_client_on_the_policy_s_floor(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        guard, _ = _two_lists(pki)
        client = HttpClient()
        built: list[httpx.AsyncClient] = []
        build = httpx.AsyncClient.__init__

        def spy(self: httpx.AsyncClient, *args: Any, **kwargs: Any) -> None:
            built.append(self)
            build(self, *args, **kwargs)

        monkeypatch.setattr(httpx.AsyncClient, "__init__", spy)

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="tls12", pki=pki) as legacy,
        ):
            # No requirement selects either: the policy's own floor, TLS 1.2, is theirs.
            client.admit_service(f"{legacy.url}/a", target="http_service:legacy-a")
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(f"{legacy.url}/b", target="http_service:legacy-b")

            try:
                for name in "ab":
                    await client.request("GET", f"{legacy.url}/{name}/entries")

                await client.request("GET", "/")

            finally:
                await client.close()

        # The shared client, held to its list, and one for both services on the policy's floor.
        assert len(built) == 2
        assert legacy.received.count(b"GET /") == 2
        assert api.negotiated == ["X25519MLKEM768", "X25519MLKEM768"]

    async def test_a_service_nested_in_another_s_is_held_to_its_own_list(self, pki: Pki) -> None:
        guard, _ = _two_lists(pki, inner="secp256r1mlkem768")
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024:SecP256r1MLKEM768") as service,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(f"{service.url}/api", target="http_service:ledger")
            client.admit_service(f"{service.url}/api/private", target="http_service:inner")

            try:
                # Under both services: it runs on the outer one's client, whose list the inner
                # one does not permit.
                with pytest.raises(CoreException) as caught:
                    await client.request("GET", f"{service.url}/api/private/entries")

            finally:
                await client.close()

        _refused(caught, "http_service:inner")
        assert service.received == b""

    @pytest.mark.parametrize("outer_first", [True, False], ids=["outer-first", "inner-first"])
    @pytest.mark.parametrize(
        ("outer", "inner", "groups", "carried"),
        [
            (
                ("secp384r1mlkem1024", "secp256r1mlkem768"),
                "secp256r1mlkem768",
                "SecP384r1MLKEM1024:SecP256r1MLKEM768",
                "SecP256r1MLKEM768",
            ),
            (
                ("x25519mlkem768", "secp384r1mlkem1024"),
                "x25519mlkem768",
                "X25519MLKEM768:SecP384r1MLKEM1024",
                "X25519MLKEM768",
            ),
        ],
        ids=["inner-s-own-client", "the-open-client"],
    )
    async def test_a_request_under_two_services_runs_on_a_client_both_permit(
        self,
        pki: Pki,
        outer: tuple[str, ...],
        inner: str,
        groups: str,
        carried: str,
        outer_first: bool,
    ) -> None:
        guard, _ = _two_lists(pki, outer=outer, inner=inner)
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups=groups) as service,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            services = [
                (f"{service.url}/v1", "http_service:outer"),
                (f"{service.url}/v1/search", "http_service:inner"),
            ]

            for base, target in services if outer_first else services[::-1]:
                client.admit_service(base, target=target)

            try:
                # The outer service permits the inner one's list, which the open client holds
                # where the inner service has no client of its own; whichever is declared first.
                await client.request("GET", f"{service.url}/v1/search/entries")

            finally:
                await client.close()

        assert service.received.count(b"GET /v1/search/entries") == 1
        assert service.negotiated[-1] == carried

    async def test_services_on_one_base_url_are_each_held_to_their_own_list(self, pki: Pki) -> None:
        guard, _ = _two_lists(pki, inner="secp256r1mlkem768")
        client = HttpClient()

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024:SecP256r1MLKEM768") as service,
        ):
            client.admit_service(service.url, target="http_service:ledger")
            client.admit_service(service.url, target="http_service:inner")
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")

            try:
                # It runs on the first one's client, whose list the second does not permit.
                with pytest.raises(CoreException) as caught:
                    await client.request("GET", f"{service.url}/entries")

            finally:
                await client.close()

        _refused(caught, "http_service:inner")
        assert service.received == b""

    async def test_a_service_refused_under_an_admitted_base_stays_refused(self, pki: Pki) -> None:
        guard, _ = _two_lists(pki)
        client = HttpClient()

        with TlsPeer(mode="good", pki=pki) as peer:
            await client.initialize(
                peer.url, transport_guard=guard, transport_target="forze_http:a"
            )

            try:
                # The peer offers none of the ledger's groups.
                with pytest.raises(CoreException):
                    client.admit_service(f"{peer.url}/v1", target="http_service:ledger")

                with pytest.raises(CoreException) as caught:
                    await client.request("GET", f"{peer.url}/v1/entries")

            finally:
                await client.close()

        _refused(caught, "http_service:ledger")
        assert peer.received == b""

    async def test_a_refused_equal_group_service_under_an_admitted_base_stays_refused(
        self, pki: Pki
    ) -> None:
        guard, _ = _strict(ca_file=pki.ca_file)
        client = HttpClient()

        with TlsPeer(mode="good", pki=pki) as peer:
            await client.initialize(
                peer.url, transport_guard=guard, transport_target="forze_http:a"
            )
            url = peer.url
            # The peer goes away after the parent base was admitted: the service's own probe
            # fails, though its group list equals the parent's.
            peer.__exit__(None, None, None)

            try:
                with pytest.raises(CoreException):
                    client.admit_service(f"{url}/v1", target="http_service:svc")

                with pytest.raises(CoreException) as caught:
                    await client.request("GET", f"{url}/v1/entries")

            finally:
                await client.close()

        _refused(caught, "http_service:svc")

    async def test_a_service_a_new_guard_brings_reports_the_lane_s_own_floor(
        self, pki: Pki
    ) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        kex = CryptoRequirement(
            id="transport.kex",
            purpose=CryptoPurpose.TRANSPORT,
            permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
        )
        runtime = TransportGuard(
            policy=TransportPolicy(
                enforce=True, ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3
            ),
            production=True,
            evidence=TransportEvidence(
                ledger=ledger,
                policy=CryptoPolicy(name="app/1", requirements=(kex,), mode="enforce"),
            ),
        )
        client = HttpClient()

        with TlsPeer(mode="good", pki=pki) as peer:
            await client.initialize()
            client.admit_service(
                peer.url, target="http_service:svc", transport_guard=runtime
            )

            try:
                await client.request("GET", f"{peer.url}/entries")

            finally:
                await client.close()

        assert peer.negotiated == ["X25519MLKEM768", "X25519MLKEM768"]
        assert _status(runtime, ledger, "http_service:svc")[0] == "pass"

    async def test_a_request_carried_on_the_shared_client_reports_that_client_s_facts(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        guard, _ = _two_lists(pki, inner="x25519mlkem768")
        client = HttpClient()
        policies: dict[str, Any] = {}
        original = http_transport_module.url_leg

        def spy(url: str, *, target: str, policy: Any, **kwargs: Any) -> Any:
            policies[target] = policy

            return original(url, target=target, policy=policy, **kwargs)

        monkeypatch.setattr(http_transport_module, "url_leg", spy)

        with TlsPeer(mode="good", pki=pki) as api, TlsPeer(mode="good", pki=pki) as service:
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            client.admit_service(f"{service.url}/v1", target="http_service:legacy")
            client.admit_service(f"{service.url}/v1/inner", target="http_service:inner")

            try:
                policies.clear()
                await client.request("GET", f"{service.url}/v1/inner/entries")

            finally:
                await client.close()

        # Carried on the shared client, the legacy service is judged with that client's floor.
        assert policies["http_service:legacy"].min_tls is TlsFloor.TLS1_3

    async def test_services_under_guards_with_different_anchors_do_not_share_a_lane(
        self, pki: Pki, tmp_path: Path
    ) -> None:
        other = make_pki(tmp_path)
        first_guard, _ = _strict(ca_file=pki.ca_file)
        second_guard, second_ledger = _strict(ca_file=other.ca_file)
        client = HttpClient()

        with TlsPeer(mode="good", pki=pki) as first, TlsPeer(mode="good", pki=other) as second:
            await client.initialize()
            client.admit_service(
                f"{first.url}/a", target="http_service:a", transport_guard=first_guard
            )
            client.admit_service(
                f"{second.url}/b", target="http_service:b", transport_guard=second_guard
            )

            try:
                await client.request("GET", f"{first.url}/a/x")
                await client.request("GET", f"{second.url}/b/x")

            finally:
                await client.close()

        assert set(second.negotiated) == {"X25519MLKEM768"}
        assert _status(second_guard, second_ledger, "http_service:b")[0] == "pass"

    async def test_the_shared_context_keeps_the_facts_that_built_it_after_adoption(
        self, pki: Pki
    ) -> None:
        kex = CryptoRequirement(
            id="transport.kex",
            purpose=CryptoPurpose.TRANSPORT,
            component_prefix="B",
            permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
        )
        opening = TransportGuard(
            policy=TransportPolicy(enforce=True, ca_file=pki.ca_file),
            production=True,
            evidence=TransportEvidence(
                ledger=InMemoryCryptoEvidenceLedger(),
                policy=CryptoPolicy(name="app/1", requirements=(kex,), mode="enforce"),
            ),
        )
        runtime = TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3),
            production=True,
        )
        client = HttpClient()

        with TlsPeer(mode="tls12", pki=pki) as peer:
            await client.initialize(transport_guard=opening, transport_target="A")
            await client.initialize(transport_guard=runtime, transport_target="B")

            try:
                with pytest.raises(CoreException) as caught:
                    await client.request("GET", f"{peer.url}/entries")

            finally:
                await client.close()

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["target"] == "B"  # type: ignore[index]
        assert peer.accepts == 0

    async def test_a_failed_re_admission_removes_the_service_s_previous_admission(
        self, pki: Pki
    ) -> None:
        guard, _ = _strict(ca_file=pki.ca_file, ttl=timedelta(milliseconds=20))
        client = HttpClient()

        with TlsPeer(mode="good", pki=pki) as peer:
            await client.initialize(
                peer.url, transport_guard=guard, transport_target="forze_http:a"
            )
            url = peer.url
            client.admit_service(f"{url}/v1", target="http_service:svc")
            time.sleep(0.05)
            peer.__exit__(None, None, None)

            try:
                with pytest.raises(CoreException):
                    client.admit_service(f"{url}/v1", target="http_service:svc")

                with pytest.raises(CoreException) as caught:
                    await client.request("GET", f"{url}/v1/entries")

            finally:
                await client.close()

        _refused(caught, "http_service:svc")

    async def test_a_service_s_own_client_is_not_opened_under_a_changed_proxy_environment(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        guard, _ = _two_lists(pki)
        client = HttpClient()

        # The client opens with no proxy, whatever the process's environment carries.
        for name in (
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
        ):
            monkeypatch.delenv(name, raising=False)

        with (
            TlsPeer(mode="good", pki=pki) as api,
            TlsPeer(mode="good", pki=pki, groups="SecP384r1MLKEM1024") as ledger_peer,
        ):
            await client.initialize(api.url, transport_guard=guard, transport_target="forze_http:a")
            # The open client kept no proxy; one built now would read this one.
            monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")

            try:
                with pytest.raises(CoreException) as caught:
                    client.admit_service(ledger_peer.url, target="http_service:ledger")

            finally:
                await client.close()

        assert caught.value.kind == "configuration"
        assert ledger_peer.negotiated == []


def _two_lists(
    pki: Pki, **lists: str | tuple[str, ...]
) -> tuple[TransportGuard, InMemoryCryptoEvidenceLedger]:
    """A strict guard holding the shared HTTP client to ``x25519mlkem768`` and the ledger service
    to ``secp384r1mlkem1024``: two requirements, two lists. Each of *lists* holds the services
    under ``http_service:<name>`` to one list more, of its suite or suites."""

    ledger = InMemoryCryptoEvidenceLedger()
    requirements = (
        CryptoRequirement(
            id="transport.kex",
            purpose=CryptoPurpose.TRANSPORT,
            component_prefix="forze_http:",
            permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
        ),
        CryptoRequirement(
            id="transport.kex.ledger",
            purpose=CryptoPurpose.TRANSPORT,
            component_prefix="http_service:ledger",
            permitted_suites=frozenset({SuiteId("secp384r1mlkem1024")}),
        ),
        *(
            CryptoRequirement(
                id=f"transport.kex.{name}",
                purpose=CryptoPurpose.TRANSPORT,
                component_prefix=f"http_service:{name}",
                permitted_suites=frozenset(
                    SuiteId(each) for each in ((suite,) if isinstance(suite, str) else suite)
                ),
            )
            for name, suite in lists.items()
        ),
    )
    evidence = TransportEvidence(
        ledger=ledger, policy=CryptoPolicy(name="app/1", requirements=requirements, mode="enforce")
    )
    policy = TransportPolicy(enforce=True, ca_file=pki.ca_file)

    return TransportGuard(policy=policy, production=True, evidence=evidence), ledger
