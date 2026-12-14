"""The runtime binds a transport guard from its posture, and routed clients admit with it."""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    CryptoEvidenceDepKey,
    CryptoPolicy,
    CryptoPolicyDepKey,
    CryptoPurpose,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.contracts.deps import Deps
from forze.application.contracts.tenancy import routed_client_base as routed_module
from forze.application.contracts.tenancy.routed_client_base import RoutedTenantClientBase
from forze.application.contracts.transport import (
    NOT_JUDGED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportGuardDepKey,
    TransportLeg,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.application.execution import (
    CryptoDepsModule,
    DeploymentProfile,
    Exempt,
    ProductionPosture,
    build_runtime,
)
from forze.application.execution.deps import DepsRegistry
from forze.application.execution.lifecycle.builtin import routed_client_lifecycle_step
from forze.application.execution.lifecycle.builtin.transport_reprobe import (
    TRANSPORT_REPROBE_STEP,
)
from forze.application.execution.runtime import ExecutionRuntime
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze_kms.local import LocalKeyManagement

# ----------------------- #


class _Settings(BaseModel):
    env: str | None = None


def _posture(env: str | None = None, **kwargs: Any) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(env=env),
        environment="env",
        non_production=frozenset({"dev"}),
        **kwargs,
    )


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(guard_module, "logger", logger)
    monkeypatch.setattr(routed_module, "logger", logger)

    return logger


# ....................... #


class TestThePosture:
    def test_the_floor_reports_by_default(self) -> None:
        assert _posture().transport == TransportPolicy()

    def test_a_transport_that_is_not_a_policy_is_refused(self) -> None:
        with pytest.raises(CoreException):
            _posture(transport={"enforce": True})


class TestTheRuntimeBinding:
    def _bound(self, runtime: ExecutionRuntime) -> TransportGuard:
        return runtime.scope_deps.store.plain_deps[TransportGuardDepKey]

    def test_the_guard_carries_the_posture_s_policy_production_and_exemptions(self) -> None:
        policy = TransportPolicy(enforce=True)
        runtime = build_runtime(
            posture=_posture(
                transport=policy, exempt=(Exempt(target="forze_redis:cache", reason="sidecar"),)
            )
        )

        guard = self._bound(runtime)

        assert guard.policy is policy
        assert guard.production is True
        assert guard.exempt == frozenset({"forze_redis:cache"})

    def test_a_non_production_environment_is_carried_too(self) -> None:
        assert self._bound(build_runtime(posture=_posture(env="dev"))).production is False

    def test_without_a_posture_nothing_is_bound(self) -> None:
        assert TransportGuardDepKey not in build_runtime().scope_deps.store.plain_deps

    def test_a_guard_the_application_registers_is_refused(self) -> None:
        deps = DepsRegistry.from_deps(Deps.plain({TransportGuardDepKey: TransportGuard()})).freeze()

        with pytest.raises(CoreException, match="bound by the runtime"):
            ExecutionRuntime(deps=deps)


# ....................... #


class _Client:
    async def close(self) -> None:
        return None


@attrs.define(slots=True, kw_only=True)
class _Routed(RoutedTenantClientBase[_Client]):
    endpoints: dict[UUID, str] = attrs.field(factory=dict)
    built: list[UUID] = attrs.field(factory=list)

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return self.endpoints[tenant_id]

    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        self.built.append(tenant_id)

        return _Client()

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        self._pool.set_fingerprint(tenant_id, self.endpoints[tenant_id])


@attrs.define(slots=True, kw_only=True)
class _Judged(_Routed):
    def transport_leg(self, creds: str) -> TransportLeg:
        plaintext = creds.startswith("http://")

        return TransportLeg(
            target=self.leg_target,
            kind="http",
            host="tenant.example",
            channel="tcp",
            encrypted=not plaintext,
            verifies_chain=None if plaintext else True,
            verifies_hostname=None if plaintext else True,
            min_tls=None if plaintext else TlsFloor.TLS1_2,
            stack="python-ssl",
            policy_context=False,
        )


@attrs.define(slots=True, kw_only=True)
class _FailsOneClose(_Judged):
    failures: int = 1

    async def _dispose_client(self, client: _Client) -> None:
        if self.failures:
            self.failures -= 1
            raise RuntimeError("close failed")


@attrs.define(slots=True, kw_only=True)
class _BuildsOnCue(_Judged):
    """Holds each build at its client's construction until the test lets it go on."""

    building: asyncio.Event = attrs.field(factory=asyncio.Event)
    proceed: asyncio.Event = attrs.field(factory=asyncio.Event)
    disposed: list[_Client] = attrs.field(factory=list[_Client])

    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        self.building.set()
        await self.proceed.wait()
        self.built.append(tenant_id)

        return _Client()

    async def _dispose_client(self, client: _Client) -> None:
        self.disposed.append(client)


def _routed(cls: type[_Routed], tenant: list[UUID], **kwargs: Any) -> _Routed:
    return cls(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        **kwargs,
    )


_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)


class TestRoutedClients:
    async def test_a_client_without_an_adapter_is_not_judged(self, spy: MagicMock) -> None:
        tenant = [uuid4()]
        routed = _routed(_Routed, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints[tenant[0]] = "https://a.example"
        await routed.startup()

        await routed._get_client()

        assert spy.warning.call_args.kwargs["rule"] == NOT_JUDGED

    async def test_without_an_adapter_enforce_refuses_and_an_exemption_admits(self, spy: MagicMock) -> None:
        tenant = [uuid4()]
        target = f"t:{uuid4().hex[:6]}"
        routed = _routed(_Routed, tenant, transport_target=target)
        routed.endpoints[tenant[0]] = "https://a.example"
        await routed.startup(transport_guard=_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await routed._get_client()

        assert caught.value.code == TRANSPORT_REFUSED
        assert routed.built == []

        exempted = _routed(_Routed, tenant, transport_target=target)
        exempted.endpoints[tenant[0]] = "https://a.example"
        await exempted.startup(transport_guard=attrs.evolve(_ENFORCING, exempt=frozenset({target})))

        await exempted._get_client()

        assert exempted.built == tenant

    async def test_only_the_plaintext_tenant_is_refused_and_a_fix_recovers(self, spy: MagicMock) -> None:
        bad, good = uuid4(), uuid4()
        tenant = [bad]
        routed = _routed(_Judged, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints |= {bad: "http://tenant.example", good: "https://tenant.example"}
        await routed.startup(transport_guard=_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await routed._get_client()

        assert caught.value.details["rules"] == [PLAINTEXT]
        assert spy.warning.call_args.args == ("transport.tenant.refused",)
        assert spy.warning.call_args.kwargs["tenant_id"] == str(bad)
        assert "tenant.example" not in repr(spy.mock_calls)

        tenant[0] = good
        await routed._get_client()
        assert routed.built == [good]

        # The refusal was not cached: the corrected secret is read on the next build.
        routed.endpoints[bad] = "https://tenant.example"
        tenant[0] = bad
        await routed._get_client()
        assert routed.built == [good, bad]

    async def test_a_target_given_at_construction_outlives_the_step_s(self) -> None:
        routed = _routed(_Routed, [uuid4()], transport_target="http_service:billing")

        await routed.startup(transport_target="forze_http:routed")

        assert routed.leg_target == "http_service:billing"

    async def test_without_a_target_the_class_names_one(self) -> None:
        assert _routed(_Routed, [uuid4()]).leg_target.endswith(":_Routed")

    async def test_its_lifecycle_step_binds_the_runtime_s_guard_and_target(self) -> None:
        routed = _routed(_Routed, [uuid4()])
        posture = _posture(transport=TransportPolicy(enforce=True))
        runtime = build_runtime(
            lifecycle_steps=routed_client_lifecycle_step("tenant_api", client=routed),
            posture=posture,
        )

        async with runtime.scope():
            assert routed.transport_guard is runtime.scope_deps.store.plain_deps[TransportGuardDepKey]
            assert routed.leg_target == f"{_Routed.__module__.split('.')[0]}:tenant_api"

    async def test_a_later_guard_drops_the_clients_built_before_it(self, spy: MagicMock) -> None:
        tenant = [uuid4()]
        routed = _routed(_Judged, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints[tenant[0]] = "http://tenant.example"
        await routed.startup()
        await routed._get_client()

        await routed.startup(transport_guard=_ENFORCING)

        # The client built under the report-only default is not served under the new guard.
        with pytest.raises(CoreException) as caught:
            await routed._get_client()

        assert caught.value.details["rules"] == [PLAINTEXT]

    async def test_a_retry_finishes_a_change_of_guard_an_eviction_cut_short(self) -> None:
        first, second = uuid4(), uuid4()
        tenant = [first]
        routed = _routed(_FailsOneClose, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints |= {first: "http://a.tenant.example", second: "http://b.tenant.example"}
        await routed.startup()
        await routed._get_client()
        tenant[0] = second
        await routed._get_client()

        with pytest.raises(RuntimeError):
            await routed.startup(transport_guard=_ENFORCING)

        await routed.startup(transport_guard=_ENFORCING)

        for each in (first, second):
            tenant[0] = each

            with pytest.raises(CoreException) as caught:
                await routed._get_client()

            assert caught.value.details["rules"] == [PLAINTEXT]

    async def test_a_target_the_step_gives_drops_the_clients_built_under_the_class_s(self) -> None:
        tenant = [uuid4()]
        routed = _routed(_Judged, tenant)
        routed.endpoints[tenant[0]] = "http://tenant.example"
        guard = attrs.evolve(_ENFORCING, exempt=frozenset({routed.leg_target}))
        await routed.startup(transport_guard=guard)
        await routed._get_client()

        await routed.startup(transport_guard=guard, transport_target="t:named")

        with pytest.raises(CoreException) as caught:
            await routed._get_client()

        assert caught.value.details == {"target": "t:named", "rules": [PLAINTEXT]}

    @pytest.mark.parametrize("guarded", [False, True])
    async def test_a_client_built_while_a_guard_is_adopted_is_admitted_under_it(
        self, guarded: bool
    ) -> None:
        tenant = [uuid4()]
        target = f"t:{uuid4().hex[:6]}"
        routed = _routed(_BuildsOnCue, tenant, transport_target=target, guarded=guarded)
        assert isinstance(routed, _BuildsOnCue)
        routed.endpoints[tenant[0]] = "http://tenant.example"
        await routed.startup()

        async def access() -> _Client:
            async with routed.client_scope() as client:
                return client

        build = asyncio.create_task(access())
        await routed.building.wait()
        await routed.adopt_transport(transport_guard=_ENFORCING)
        routed.proceed.set()

        with pytest.raises(CoreException) as caught:
            await build

        assert caught.value.details == {"target": target, "rules": [PLAINTEXT]}
        assert len(routed.disposed) == 1
        assert routed.pool_stats().size == 0

        # Nothing was cached: the next access builds again, and is refused again.
        with pytest.raises(CoreException):
            await access()

        assert routed.built == tenant

    async def test_a_client_built_while_a_target_is_adopted_is_admitted_under_it(self) -> None:
        tenant = [uuid4()]
        routed = _routed(_BuildsOnCue, tenant)
        assert isinstance(routed, _BuildsOnCue)
        routed.endpoints[tenant[0]] = "http://tenant.example"
        guard = attrs.evolve(_ENFORCING, exempt=frozenset({routed.leg_target}))
        await routed.startup(transport_guard=guard)

        build = asyncio.create_task(routed._get_client())
        await routed.building.wait()
        await routed.adopt_transport(transport_guard=guard, transport_target="t:named")
        routed.proceed.set()

        with pytest.raises(CoreException) as caught:
            await build

        assert caught.value.details == {"target": "t:named", "rules": [PLAINTEXT]}
        assert routed._peek_client(tenant[0]) is None

    async def test_a_client_admitted_under_a_guard_adopted_mid_build_is_recorded_with_it(
        self,
    ) -> None:
        before, after = MagicMock(), MagicMock()
        tenant = [uuid4()]
        routed = _routed(_BuildsOnCue, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        assert isinstance(routed, _BuildsOnCue)
        routed.endpoints[tenant[0]] = "https://tenant.example"
        await routed.startup(transport_guard=TransportGuard(evidence=before))

        build = asyncio.create_task(routed._get_client())
        await routed.building.wait()
        await routed.adopt_transport(transport_guard=TransportGuard(evidence=after))
        routed.proceed.set()
        client = await build

        source = before.admitted.call_args.kwargs["tenant"]
        before.forget.assert_called_once_with(source)
        assert after.admitted.call_args.kwargs["tenant"] == source
        assert routed._peek_client(tenant[0]) is client

        await routed.evict_tenant(tenant[0])

        after.forget.assert_called_once_with(source)
        assert routed.disposed == [client]

    @pytest.mark.parametrize("guarded", [False, True])
    async def test_a_client_built_across_one_guard_is_dropped_by_the_next(
        self, guarded: bool
    ) -> None:
        tenant = [uuid4()]
        target = f"t:{uuid4().hex[:6]}"
        routed = _routed(_BuildsOnCue, tenant, transport_target=target, guarded=guarded)
        assert isinstance(routed, _BuildsOnCue)
        routed.endpoints[tenant[0]] = "http://tenant.example"
        await routed.startup()

        async def access() -> _Client:
            async with routed.client_scope() as client:
                return client

        build = asyncio.create_task(access())
        await routed.building.wait()
        await routed.adopt_transport(transport_guard=TransportGuard())
        routed.proceed.set()
        client = await build

        await routed.adopt_transport(transport_guard=_ENFORCING)

        assert routed.disposed == [client]

        with pytest.raises(CoreException) as caught:
            await access()

        assert caught.value.details == {"target": target, "rules": [PLAINTEXT]}

    async def test_the_same_guard_again_keeps_them(self) -> None:
        tenant = [uuid4()]
        routed = _routed(_Judged, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints[tenant[0]] = "https://tenant.example"
        await routed.startup(transport_guard=_ENFORCING)
        await routed._get_client()

        await routed.startup(transport_guard=_ENFORCING)
        await routed._get_client()

        assert routed.built == tenant


# ....................... #


@attrs.define(slots=True, kw_only=True)
class _FailsToBuild(_Judged):
    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        raise RuntimeError("boom")


class TestTenantEvidence:
    async def test_each_tenant_s_leg_is_its_own_source_until_evicted(self) -> None:
        evidence = MagicMock()
        tenant = [uuid4()]
        routed = _routed(_Judged, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints[tenant[0]] = "https://tenant.example"
        await routed.startup(transport_guard=TransportGuard(evidence=evidence))
        await routed._get_client()

        source = evidence.admitted.call_args.kwargs["tenant"]
        await routed.evict_tenant(tenant[0])

        assert source[:2] == (id(routed), tenant[0])
        evidence.forget.assert_called_once_with(source)

    async def test_tenants_sharing_a_client_keep_its_source_until_the_last_lets_go(self) -> None:
        evidence = MagicMock()
        first, second = uuid4(), uuid4()
        tenant = [first]
        routed = _routed(_Judged, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        # One fingerprint, so the pool builds one client for both.
        routed.endpoints |= {first: "https://tenant.example", second: "https://tenant.example"}
        await routed.startup(transport_guard=TransportGuard(evidence=evidence))
        await routed._get_client()
        tenant[0] = second
        await routed._get_client()

        await routed.evict_tenant(first)
        forgotten_while_shared = evidence.forget.call_count
        await routed.evict_tenant(second)

        assert routed.built == [first]
        assert evidence.admitted.call_count == 1
        assert forgotten_while_shared == 0
        evidence.forget.assert_called_once_with(evidence.admitted.call_args.kwargs["tenant"])

    async def test_a_tenant_s_new_client_keeps_its_record_when_the_old_one_goes(self) -> None:
        ledger = InMemoryCryptoEvidenceLedger()
        evidence = TransportEvidence(
            ledger=ledger, policy=CryptoPolicy(name="app/1", mode="report")
        )
        first, second = uuid4(), uuid4()
        tenant = [first]
        target = f"t:{uuid4().hex[:6]}"
        routed = _routed(_Judged, tenant, transport_target=target)
        routed.endpoints |= {first: "https://tenant.example", second: "https://tenant.example"}
        await routed.startup(transport_guard=TransportGuard(evidence=evidence))
        await routed._get_client()
        tenant[0] = second
        await routed._get_client()

        # The first tenant's credentials rotate: its new client is built while the old one,
        # still held by the second tenant, lives on.
        await routed.evict_tenant(first)
        routed.endpoints[first] = "https://tenant.example/rotated"
        tenant[0] = first
        await routed._get_client()
        await routed.evict_tenant(second)

        assert routed.built == [first, first]
        assert ledger.current(target, CryptoPurpose.TRANSPORT) is not None

    async def test_a_client_that_fails_to_build_leaves_no_source(self) -> None:
        evidence = MagicMock()
        tenant = [uuid4()]
        routed = _routed(_FailsToBuild, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints[tenant[0]] = "https://tenant.example"
        await routed.startup(transport_guard=TransportGuard(evidence=evidence))

        with pytest.raises(RuntimeError):
            await routed._get_client()

        evidence.forget.assert_called_once_with(evidence.admitted.call_args.kwargs["tenant"])

    async def test_a_leg_that_fails_to_record_is_not_reported_as_refused(
        self, spy: MagicMock
    ) -> None:
        # Only a refusal is logged as one; any other failure still drops what the build showed.
        evidence = MagicMock()
        evidence.admitted.side_effect = RuntimeError("ledger unavailable")
        tenant = [uuid4()]
        routed = _routed(_Judged, tenant, transport_target=f"t:{uuid4().hex[:6]}")
        routed.endpoints[tenant[0]] = "https://tenant.example"
        await routed.startup(transport_guard=TransportGuard(evidence=evidence))

        with pytest.raises(RuntimeError, match="ledger unavailable"):
            await routed._get_client()

        assert routed.built == []
        evidence.forget.assert_called_once_with(evidence.admitted.call_args.kwargs["tenant"])
        assert ("transport.tenant.refused",) not in [c.args for c in spy.warning.call_args_list]


def _crypto(ttl: timedelta = timedelta(minutes=15)) -> CryptoDepsModule:
    return CryptoDepsModule(
        kms=LocalKeyManagement(keys={"k": b"M" * 32}),
        directory=StaticKeyDirectory(KeyRef(key_id="k")),
        required_crypto=CryptoPolicy(name="app/1", mode="report", evidence_ttl=ttl),
    )


class TestKeyExchangeEvidence:
    def _guard(self, runtime: ExecutionRuntime) -> TransportGuard:
        return runtime.scope_deps.store.plain_deps[TransportGuardDepKey]

    def test_a_posture_and_a_crypto_policy_bind_it_to_the_ledger(self) -> None:
        runtime = build_runtime(_crypto(), posture=_posture())
        evidence = self._guard(runtime).evidence
        plain = runtime.scope_deps.store.plain_deps

        assert isinstance(evidence, TransportEvidence)
        assert evidence.ledger is plain[CryptoEvidenceDepKey]
        assert evidence.policy is plain[CryptoPolicyDepKey]
        assert TRANSPORT_REPROBE_STEP in runtime.lifecycle.graph.steps

    def test_without_a_crypto_policy_nothing_is_recorded_or_renewed(self) -> None:
        runtime = build_runtime(posture=_posture())

        assert self._guard(runtime).evidence is None
        assert TRANSPORT_REPROBE_STEP not in runtime.lifecycle.graph.steps

    async def test_a_ledger_without_a_crypto_policy_has_a_step_that_does_nothing(self) -> None:
        runtime = build_runtime(
            deps=Deps.plain({CryptoEvidenceDepKey: InMemoryCryptoEvidenceLedger()}),
            posture=_posture(),
        )
        step = runtime.lifecycle.graph.steps[TRANSPORT_REPROBE_STEP]
        control = step.startup.control  # type: ignore[union-attr]

        async with runtime.scope():
            assert not control.running
            # Called directly: the runtime logs a failing shutdown rather than raising it.
            await step.shutdown(runtime.get_context())  # type: ignore[misc]

        assert self._guard(runtime).evidence is None

    def test_a_serverless_runtime_keeps_the_step(self) -> None:
        # Renewal is best effort: a frozen host lets a record expire, and an expired record
        # never passes; nothing waits on the loop.
        runtime = build_runtime(
            _crypto(), posture=_posture(), deployment=DeploymentProfile.SERVERLESS
        )

        assert TRANSPORT_REPROBE_STEP in runtime.lifecycle.graph.steps

    def test_without_a_posture_there_is_no_guard_to_record_it(self) -> None:
        runtime = build_runtime(_crypto())

        assert TRANSPORT_REPROBE_STEP not in runtime.lifecycle.graph.steps

    async def test_its_step_renews_while_the_runtime_runs(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ticks: list[object] = []
        monkeypatch.setattr(TransportEvidence, "reprobe_due", lambda self: ticks.append(self))
        runtime = build_runtime(_crypto(timedelta(milliseconds=40)), posture=_posture())
        step = runtime.lifecycle.graph.steps[TRANSPORT_REPROBE_STEP]
        control = step.startup.control  # type: ignore[union-attr]

        async with runtime.scope():
            assert control.running
            await asyncio.sleep(0.1)

        assert ticks
        assert not control.running

    async def test_its_step_wakes_when_a_record_lapses_before_the_next_tick(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ticks: list[object] = []

        def due(self: TransportEvidence) -> timedelta:
            ticks.append(self)
            return timedelta(milliseconds=5)

        monkeypatch.setattr(TransportEvidence, "reprobe_due", due)
        # A tick a quarter of a minute apart; the lapses come sooner.
        runtime = build_runtime(_crypto(timedelta(minutes=1)), posture=_posture())
        step = runtime.lifecycle.graph.steps[TRANSPORT_REPROBE_STEP]
        control = step.startup.control  # type: ignore[union-attr]

        async with runtime.scope():
            await asyncio.sleep(0.1)

        assert len(ticks) > 1
        assert not control.running

    async def test_its_shutdown_waits_for_the_probes_in_flight(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ended: list[bool] = []

        def when_idle(self: TransportEvidence, callback: Any) -> None:
            def last_probe_ends() -> None:
                time.sleep(0.05)
                ended.append(True)
                callback()

            threading.Thread(target=last_probe_ends, daemon=True).start()

        monkeypatch.setattr(TransportEvidence, "when_idle", when_idle)
        runtime = build_runtime(_crypto(), posture=_posture())

        async with runtime.scope():
            pass

        assert ended == [True]
