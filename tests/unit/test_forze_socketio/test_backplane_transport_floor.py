"""The Socket.IO Redis backplane's leg: read as the Redis client reads it, admitted on each
connect."""

from __future__ import annotations

import ssl
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from socketio.async_redis_manager import AsyncRedisManager

import forze_redis.kernel.transport as redis_transport
import forze_socketio._redis_transport as backplane_transport
import forze_socketio.gateway_lifecycle as gateway_lifecycle
from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
)
from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    KEX_UNMET,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportPolicy,
)
from forze.application.execution import DepsRegistry, ExecutionRuntime
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze_kits.integrations.realtime import realtime_inbox_spec, realtime_stream_spec
from forze_mock import MockDepsModule
from forze_socketio import (
    GatewayDedup,
    RealtimeGateway,
    StreamGroupSignalSource,
    realtime_gateway_lifecycle_step,
)
from forze_socketio.manager import FanoutRedisManager
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_TARGET = "forze_socketio:FanoutRedisManager"


def _evidence() -> TransportEvidence:
    ledger = InMemoryCryptoEvidenceLedger(ttl=timedelta(minutes=15))
    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
    )
    policy = CryptoPolicy(
        name="app/1",
        requirements=(kex,),
        mode="report",
        evidence_ttl=timedelta(minutes=15),
    )
    return TransportEvidence(ledger=ledger, policy=policy)


def _strict_evidence() -> tuple[TransportGuard, TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=timedelta(minutes=15))
    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
    )
    evidence = TransportEvidence(
        ledger=ledger,
        policy=CryptoPolicy(
            name="app/1",
            requirements=(kex,),
            mode="enforce",
            evidence_ttl=timedelta(minutes=15),
        ),
    )
    guard = TransportGuard(
        policy=TransportPolicy(enforce=True),
        evidence=evidence,
        production=True,
    )
    return guard, evidence, ledger


@pytest.fixture
def connected(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Stands in for python-socketio's own connect, which opens the Redis client."""

    connect = MagicMock()
    monkeypatch.setattr(AsyncRedisManager, "_redis_connect", connect)

    return connect


def test_the_reader_is_the_redis_package_s_own() -> None:
    # The import contracts keep the packages apart, so the reader is a copy kept identical.
    assert (
        Path(backplane_transport.__file__).read_bytes()
        == Path(redis_transport.__file__).read_bytes()
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("url", "facts", "rules"),
        [
            (
                "redis://cache.example:6380/0",
                ("cache.example", 6380, "tcp", False, None),
                (PLAINTEXT,),
            ),
            ("rediss://cache.example/0", ("cache.example", 6379, "tcp", True, TlsFloor.TLS1_2), ()),
            (
                "rediss://cache.example/0?ssl_cert_reqs=none",
                ("cache.example", 6379, "tcp", True, TlsFloor.TLS1_2),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            ("redis://localhost:6379/0", ("localhost", 6379, "loopback", False, None), ()),
            ("unix:///run/redis.sock", ("/run/redis.sock", None, "unix", False, None), ()),
            (
                "valkeys://cache.example:6380",
                ("cache.example", 6380, "tcp", None, None),
                (UNDETERMINED,),
            ),
            (
                "redis+sentinel://s1.example:26379/primary",
                ("s1.example", 26379, "tcp", None, None),
                (UNDETERMINED,),
            ),
            # The data connection goes to the master the Sentinel names, wherever it is.
            (
                "redis+sentinel://127.0.0.1:26379/primary",
                ("127.0.0.1", 26379, "tcp", None, None),
                (UNDETERMINED,),
            ),
            (
                "valkey+sentinel://localhost:26379/primary",
                ("localhost", 26379, "tcp", None, None),
                (UNDETERMINED,),
            ),
            ("valkeys://[broken", (None, None, "tcp", None, None), (UNDETERMINED,)),
        ],
    )
    def test_facts_and_findings(
        self, url: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        manager = FanoutRedisManager(url, transport_guard=TransportGuard())
        derived = _leg(manager)

        assert (
            derived.host,
            derived.port,
            derived.channel,
            derived.encrypted,
            derived.min_tls,
        ) == facts
        assert derived.target == _TARGET
        assert not derived.accepts_context
        assert TransportGuard().findings(derived) == rules

    def test_the_policy_fills_a_tls_url_and_the_caller_s_options_win(
        self, connected: MagicMock
    ) -> None:
        policy = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)
        manager = FanoutRedisManager(
            "rediss://cache.example/0",
            transport_guard=TransportGuard(policy=policy),
            redis_options={"ssl_ca_certs": "/own/ca.pem"},
        )

        manager._redis_connect()

        assert manager.redis_options == {
            "ssl_ca_certs": "/own/ca.pem",
            "ssl_min_version": ssl.TLSVersion.TLSv1_3,
        }
        assert TransportGuard(policy=policy).findings(_leg(manager, policy)) == ()

    @pytest.mark.parametrize("option", ["ssl_ca_path", "ssl_ca_data"])
    def test_any_ca_option_of_the_caller_s_keeps_the_policy_ca_out(
        self, connected: MagicMock, option: str
    ) -> None:
        # redis-py loads every CA option it is given, so a fill beside the caller's would add trust.
        policy = TransportPolicy(ca_file="/etc/ca.pem")
        manager = FanoutRedisManager(
            "rediss://cache.example/0",
            transport_guard=TransportGuard(policy=policy),
            redis_options={option: "own"},
        )

        manager._redis_connect()

        assert manager.redis_options == {option: "own"}

    @pytest.mark.parametrize("option", ["ssl_ca_certs", "ssl_ca_path", "ssl_ca_data"])
    def test_a_ca_option_the_caller_leaves_unset_keeps_the_policy_ca(
        self, connected: MagicMock, option: str
    ) -> None:
        # redis-py reads a CA option set to None as unset, so it loads no anchor of the caller's.
        policy = TransportPolicy(ca_file="/etc/ca.pem")
        manager = FanoutRedisManager(
            "rediss://cache.example/0",
            transport_guard=TransportGuard(policy=policy),
            redis_options={option: None},
        )

        manager._redis_connect()

        assert manager.redis_options["ssl_ca_certs"] == "/etc/ca.pem"

    @pytest.mark.parametrize(
        ("mode", "verified", "rules"),
        [
            (ssl.CERT_REQUIRED, (True, True), ()),
            (ssl.CERT_OPTIONAL, (True, True), ()),
            (ssl.CERT_NONE, (False, False), (CHAIN_OFF, HOSTNAME_OFF)),
        ],
        ids=["required", "optional", "none"],
    )
    def test_a_verify_mode_option_reads_as_its_name(
        self, mode: ssl.VerifyMode, verified: tuple[bool, bool], rules: tuple[str, ...]
    ) -> None:
        # redis-py takes an ``ssl.VerifyMode`` as well as its name.
        derived = backplane_transport.leg(
            "rediss://cache.example/0", target=_TARGET, options={"ssl_cert_reqs": mode}
        )

        assert (derived.verifies_chain, derived.verifies_hostname) == verified
        assert TransportGuard().findings(derived) == rules

    def test_without_a_fill_a_tls13_floor_is_below(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        manager = FanoutRedisManager("rediss://cache.example/0?ssl_min_version=771")

        assert TransportGuard(policy=policy).findings(_leg(manager, policy)) == (FLOOR_BELOW,)


class TestWhereItIsAdmitted:
    def test_a_guard_it_is_built_with_refuses_at_once(self, connected: MagicMock) -> None:
        with pytest.raises(CoreException) as caught:
            FanoutRedisManager("redis://cache.example/0", transport_guard=_ENFORCING)

        assert caught.value.details == {"target": _TARGET, "rules": [PLAINTEXT]}
        connected.assert_not_called()

    def test_an_adopted_guard_judges_the_leg_at_once(self, connected: MagicMock) -> None:
        manager = FanoutRedisManager("redis://cache.example/0")

        with pytest.raises(CoreException):
            manager.adopt_transport_guard(_ENFORCING)

        connected.assert_not_called()

    def test_a_refused_first_adopted_guard_leaves_the_manager_as_it_was(
        self, connected: MagicMock
    ) -> None:
        manager = FanoutRedisManager("redis://cache.example/0", redis_options={"socket_timeout": 5})
        before_options = dict(manager.redis_options)
        assert manager._FanoutRedisManager__guard is None  # type: ignore[attr-defined]

        with pytest.raises(CoreException):
            manager.adopt_transport_guard(_ENFORCING)

        assert manager._FanoutRedisManager__guard is None  # type: ignore[attr-defined]
        assert manager.redis_options == before_options
        connected.assert_not_called()

    def test_each_connect_is_admitted(self, connected: MagicMock) -> None:
        guard = MagicMock(policy=TransportPolicy())
        manager = FanoutRedisManager("rediss://cache.example/0", transport_guard=guard)

        manager._redis_connect()
        manager._redis_connect()

        # Once when it is built, then before each connect.
        assert guard.admit.call_count == 3
        assert connected.call_count == 2

    def test_a_refused_connect_never_reaches_redis(self, connected: MagicMock) -> None:
        manager = FanoutRedisManager("redis://cache.example/0")
        manager._FanoutRedisManager__guard = _ENFORCING  # type: ignore[attr-defined]

        with pytest.raises(CoreException) as caught:
            manager._redis_connect()

        assert caught.value.details == {"target": _TARGET, "rules": [PLAINTEXT]}
        connected.assert_not_called()

    async def test_the_gateway_step_binds_the_runtime_s_guard(
        self, connected: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(gateway_lifecycle, "transport_guard_of", lambda deps: _ENFORCING)
        sio = MagicMock(manager=FanoutRedisManager("redis://cache.example/0"))
        gateway = RealtimeGateway(
            sio=sio,
            source=StreamGroupSignalSource(stream_spec=realtime_stream_spec()),
            dedup=GatewayDedup(inbox_spec=realtime_inbox_spec(), tx_route="mock"),
        )
        step = realtime_gateway_lifecycle_step(gateway)
        runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

        async with runtime.scope():
            with pytest.raises(CoreException) as caught:
                await step.startup(runtime.get_context())

        assert caught.value.details == {"target": _TARGET, "rules": [PLAINTEXT]}
        assert step.startup.task is None  # type: ignore[attr-defined]


class TestTheOwner:
    def test_each_manager_admits_its_leg_with_its_own_owner(
        self, connected: MagicMock
    ) -> None:
        evidence = _evidence()
        first = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        second = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )

        sources = [key for key in evidence._targets[_TARGET].sources if key[1] == "leg"]
        owners = {
            first._FanoutRedisManager__owner,  # type: ignore[attr-defined]
            second._FanoutRedisManager__owner,  # type: ignore[attr-defined]
        }

        assert len(sources) == 2
        assert {key[0] for key in sources} == owners

    def test_adopting_a_guard_forgets_the_previous_owner_s_evidence(
        self, connected: MagicMock
    ) -> None:
        evidence = _evidence()
        manager = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        owner = manager._FanoutRedisManager__owner  # type: ignore[attr-defined]
        key = (owner, "leg", ("cache.example", 6379))
        before = evidence._targets[_TARGET].sources[key]

        manager.adopt_transport_guard(TransportGuard(evidence=evidence))

        sources = evidence._targets[_TARGET].sources

        assert list(sources) == [key]
        assert sources[key] is not before

    def test_adopting_the_first_guard_admits_with_the_owner(self, connected: MagicMock) -> None:
        evidence = _evidence()
        manager = FanoutRedisManager("rediss://cache.example/0")
        guard = TransportGuard(evidence=evidence)

        manager.adopt_transport_guard(guard)

        owner = manager._FanoutRedisManager__owner  # type: ignore[attr-defined]
        key = (owner, "leg", ("cache.example", 6379))

        assert list(evidence._targets[_TARGET].sources) == [key]
        assert manager._FanoutRedisManager__guard is guard  # type: ignore[attr-defined]

    def test_re_adopting_the_same_guard_keeps_the_owner_s_evidence(
        self, connected: MagicMock
    ) -> None:
        evidence = _evidence()
        guard = TransportGuard(evidence=evidence)
        manager = FanoutRedisManager("rediss://cache.example/0", transport_guard=guard)
        owner = manager._FanoutRedisManager__owner  # type: ignore[attr-defined]
        key = (owner, "leg", ("cache.example", 6379))
        before = evidence._targets[_TARGET].sources[key]

        manager.adopt_transport_guard(guard)

        assert evidence._targets[_TARGET].sources[key] is before

    def test_a_refused_adopted_guard_keeps_the_previous_owner_s_evidence(
        self, connected: MagicMock
    ) -> None:
        evidence = _evidence()
        previous = TransportGuard(evidence=evidence)
        manager = FanoutRedisManager(
            "rediss://cache.example/0?ssl_cert_reqs=none", transport_guard=previous
        )
        before = dict(evidence._targets[_TARGET].sources)
        refusing = TransportGuard(
            policy=TransportPolicy(enforce=True), production=True, evidence=evidence
        )

        with pytest.raises(CoreException):
            manager.adopt_transport_guard(refusing)

        assert evidence._targets[_TARGET].sources == before
        assert manager._FanoutRedisManager__guard is previous  # type: ignore[attr-defined]


class TestShutdownForgets:
    async def test_the_gateway_shutdown_forgets_the_backplane_owner_s_evidence(
        self, connected: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence = _evidence()
        keeper = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        manager = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        monkeypatch.setattr(
            gateway_lifecycle,
            "transport_guard_of",
            lambda deps: TransportGuard(evidence=evidence),
        )
        sio = MagicMock(manager=manager)
        gateway = RealtimeGateway(
            sio=sio,
            source=StreamGroupSignalSource(stream_spec=realtime_stream_spec()),
            dedup=GatewayDedup(inbox_spec=realtime_inbox_spec(), tx_route="mock"),
        )
        step = realtime_gateway_lifecycle_step(gateway)
        runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())
        manager_owner = manager._FanoutRedisManager__owner  # type: ignore[attr-defined]
        keeper_owner = keeper._FanoutRedisManager__owner  # type: ignore[attr-defined]

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await step.shutdown(ctx)

        owners = {key[0] for key in evidence._targets[_TARGET].sources if key[1] == "leg"}

        assert manager_owner not in owners
        assert keeper_owner in owners

    def test_forget_transport_evidence_is_idempotent_and_keeps_the_guard(
        self, connected: MagicMock
    ) -> None:
        evidence = _evidence()
        keeper = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        manager = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        owner = manager._FanoutRedisManager__owner  # type: ignore[attr-defined]
        keeper_owner = keeper._FanoutRedisManager__owner  # type: ignore[attr-defined]
        guard = manager._FanoutRedisManager__guard  # type: ignore[attr-defined]

        manager.forget_transport_evidence()
        manager.forget_transport_evidence()

        sources = evidence._targets[_TARGET].sources

        assert {key[0] for key in sources if key[1] == "leg"} == {keeper_owner}
        assert manager._FanoutRedisManager__guard is guard  # type: ignore[attr-defined]

        manager._redis_connect()

        re_admitted = {key[0] for key in evidence._targets[_TARGET].sources if key[1] == "leg"}

        assert re_admitted == {owner, keeper_owner}

    def test_forget_transport_evidence_without_a_guard_is_a_no_op(
        self, connected: MagicMock
    ) -> None:
        manager = FanoutRedisManager("rediss://cache.example/0")

        manager.forget_transport_evidence()

        assert manager._FanoutRedisManager__guard is None  # type: ignore[attr-defined]

    async def test_a_failed_presence_validation_leaves_no_owner_source(
        self, connected: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence = _evidence()
        manager = FanoutRedisManager("rediss://cache.example/0")
        monkeypatch.setattr(
            gateway_lifecycle,
            "transport_guard_of",
            lambda deps: TransportGuard(evidence=evidence),
        )
        gateway = RealtimeGateway(
            sio=MagicMock(manager=manager),
            source=StreamGroupSignalSource(stream_spec=realtime_stream_spec()),
            presence=SimpleNamespace(tenant_aware=True),  # type: ignore[arg-type]
            mailbox_factory=lambda _ctx: MagicMock(),
        )
        step = realtime_gateway_lifecycle_step(gateway)
        runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

        async with runtime.scope():
            with pytest.raises(CoreException) as caught:
                await step.startup(runtime.get_context())

        assert caught.value.code == "tenant_global_required"
        target = evidence._targets.get(_TARGET)
        assert target is None or not [key for key in target.sources if key[1] == "leg"]
        assert manager._FanoutRedisManager__guard is None  # type: ignore[attr-defined]


class TestStrictRefusalIsAtomic:
    def test_a_refused_strict_init_leaves_no_owner_source(self, connected: MagicMock) -> None:
        strict, evidence, ledger = _strict_evidence()

        with pytest.raises(CoreException) as caught:
            FanoutRedisManager("rediss://cache.example/0", transport_guard=strict)

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": _TARGET, "rules": [KEX_UNMET]}
        target = evidence._targets.get(_TARGET)
        assert target is None or not [key for key in target.sources if key[1] == "leg"]
        assert ledger.current(_TARGET, CryptoPurpose.TRANSPORT) is None

    def test_a_refused_strict_first_adopt_keeps_evidence_and_manager_state(
        self, connected: MagicMock
    ) -> None:
        strict, evidence, ledger = _strict_evidence()
        FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        before_sources = dict(evidence._targets[_TARGET].sources)
        before_record = ledger.current(_TARGET, CryptoPurpose.TRANSPORT)
        manager = FanoutRedisManager("rediss://cache.example/0")
        before_options = dict(manager.redis_options)

        with pytest.raises(CoreException) as caught:
            manager.adopt_transport_guard(strict)

        assert caught.value.code == TRANSPORT_REFUSED
        assert evidence._targets[_TARGET].sources == before_sources
        assert manager._FanoutRedisManager__guard is None  # type: ignore[attr-defined]
        assert manager.redis_options == before_options
        assert ledger.current(_TARGET, CryptoPurpose.TRANSPORT) is before_record

    def test_a_refused_strict_reconnect_keeps_evidence_and_options(
        self, connected: MagicMock
    ) -> None:
        strict, evidence, ledger = _strict_evidence()
        manager = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        manager._redis_connect()
        before_sources = dict(evidence._targets[_TARGET].sources)
        before_record = ledger.current(_TARGET, CryptoPurpose.TRANSPORT)
        before_options = dict(manager.redis_options)
        manager._FanoutRedisManager__guard = strict  # type: ignore[attr-defined]

        with pytest.raises(CoreException) as caught:
            manager._redis_connect()

        assert caught.value.code == TRANSPORT_REFUSED
        assert evidence._targets[_TARGET].sources == before_sources
        assert manager._FanoutRedisManager__guard is strict  # type: ignore[attr-defined]
        assert manager.redis_options == before_options
        assert ledger.current(_TARGET, CryptoPurpose.TRANSPORT) is before_record

    def test_a_refused_strict_init_beside_a_live_manager_keeps_its_source(
        self, connected: MagicMock
    ) -> None:
        strict, evidence, ledger = _strict_evidence()
        first = FanoutRedisManager(
            "rediss://cache.example/0", transport_guard=TransportGuard(evidence=evidence)
        )
        first_owner = first._FanoutRedisManager__owner  # type: ignore[attr-defined]
        before_sources = dict(evidence._targets[_TARGET].sources)
        first_key = next(
            key for key in before_sources if key[0] is first_owner and key[1] == "leg"
        )
        before_record = ledger.current(_TARGET, CryptoPurpose.TRANSPORT)

        with pytest.raises(CoreException) as caught:
            FanoutRedisManager("rediss://cache.example/0", transport_guard=strict)

        assert caught.value.details == {"target": _TARGET, "rules": [KEX_UNMET]}
        sources = evidence._targets[_TARGET].sources
        assert {key[0] for key in sources if key[1] == "leg"} == {first_owner}
        assert sources[first_key] is before_sources[first_key]
        assert ledger.current(_TARGET, CryptoPurpose.TRANSPORT) is before_record


# ....................... #


def _leg(manager: FanoutRedisManager, policy: TransportPolicy | None = None) -> Any:
    """The leg *manager* admits, as the guard it is given sees it."""

    seen = MagicMock(policy=policy or TransportPolicy())
    manager._FanoutRedisManager__guard = seen  # type: ignore[attr-defined]
    manager._FanoutRedisManager__admit()  # type: ignore[attr-defined]

    return seen.admit.call_args.args[0]


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The peer speaks no RESP: it records what the backplane sends after the handshake, and
    closes."""

    async def _ping(self, url: str, guard: TransportGuard) -> None:
        manager = FanoutRedisManager(url, transport_guard=guard)
        manager._redis_connect()

        try:
            await manager.redis.ping()

        finally:
            await manager.redis.aclose()

    async def test_the_policy_ca_fills_and_verifies_a_good_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki, raw=True) as peer:
            with pytest.raises(RedisConnectionError, match="closed"):
                await self._ping(
                    f"rediss://localhost:{peer.port}/0", _enforcing(ca_file=pki.ca_file)
                )

        assert bytes(peer.received).startswith(b"*")

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki, raw=True) as peer:
            with pytest.raises(RedisConnectionError, match="CERTIFICATE_VERIFY_FAILED"):
                await self._ping(
                    f"rediss://localhost:{peer.port}/0", _enforcing(ca_file=pki.ca_file)
                )

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_filled_tls13_floor_fails_against_a_tls12_peer(self, pki: Pki) -> None:
        guard = _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        with TlsPeer(mode="tls12", pki=pki, raw=True) as peer:
            with pytest.raises(RedisConnectionError):
                await self._ping(f"rediss://localhost:{peer.port}/0", guard)

        assert bytes(peer.received) == b""

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki, raw=True) as peer:
            with pytest.raises(CoreException) as caught:
                await self._ping(f"redis://:canary-0d4e@localhost:{peer.port}/0", _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
