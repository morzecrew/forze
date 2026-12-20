"""Proof that a resumed tenant build cannot publish under a superseded guard/target (#1184 §4)."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.tenancy.routed_client_base import RoutedTenantClientBase
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TlsFloor,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)

# ----------------------- #


class _Client:
    def __init__(
        self,
        guard: TransportGuard | None = None,
        target: str | None = None,
        close_gate: asyncio.Event | None = None,
    ) -> None:
        self.guard = guard
        self.target = target
        self.close_gate = close_gate
        self.closed = False

    async def close(self) -> None:
        self.closed = True

        if self.close_gate is not None:
            await self.close_gate.wait()


@attrs.define(slots=True, kw_only=True)
class _Routed(RoutedTenantClientBase[_Client]):
    building: asyncio.Event = attrs.field(factory=asyncio.Event)
    proceed: asyncio.Event = attrs.field(factory=asyncio.Event)
    close_gate: asyncio.Event | None = None
    created: list[_Client] = attrs.field(factory=list)

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return "db.example:5432"

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        self._pool.set_fingerprint(tenant_id, str(tenant_id))

    def transport_leg(self, creds: str) -> TransportLeg:
        return TransportLeg(
            target=self.leg_target,
            kind="database",
            host="db.example",
            port=5432,
            channel="tcp",
            encrypted=True,
            verifies_chain=True,
            verifies_hostname=True,
            min_tls=TlsFloor.TLS1_2,
            stack="libpq",
            policy_context=False,
        )

    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        client = _Client(self.transport_guard, self.leg_target, self.close_gate)
        self.created.append(client)
        self.building.set()
        await self.proceed.wait()

        return client


@attrs.define(slots=True, kw_only=True)
class _ConfirmsThenSuspends(_Routed):
    """Suspends between the base's guard confirmation and the pool's publication."""

    confirmed: asyncio.Event = attrs.field(factory=asyncio.Event)
    release: asyncio.Event = attrs.field(factory=asyncio.Event)

    async def _create_client(self, tenant_id: UUID) -> _Client:
        client = await super()._create_client(tenant_id)
        self.confirmed.set()
        await self.release.wait()

        return client


def _guard(evidence: Any) -> TransportGuard:
    return TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file="/etc/ssl/ca.pem"),
        production=True,
        evidence=evidence,
    )


def _routed(cls: type[_Routed], tenant: UUID, **kwargs: Any) -> _Routed:
    return cls(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant,
        **kwargs,
    )


# ....................... #


async def test_a_build_suspended_after_confirmation_cannot_publish_under_a_superseded_guard() -> (
    None
):
    tenant = uuid4()
    routed = _routed(_ConfirmsThenSuspends, tenant, transport_target=f"t:{uuid4().hex[:6]}")
    original = _guard(MagicMock())
    replacement = _guard(MagicMock())
    await routed.startup(transport_guard=original)
    routed.proceed.set()

    build = asyncio.create_task(routed._get_client())
    await routed.confirmed.wait()

    # The build has confirmed under the original guard but has not published yet.
    await routed.adopt_transport(transport_guard=replacement)
    routed.release.set()
    client = await build

    assert client.guard is replacement, "published a client built under the superseded guard"
    assert routed._peek_client(tenant) is client
    held = routed._sources[id(client)]
    assert held[0] is replacement
    assert len(routed.created) == 2
    assert routed.created[0].closed is True


async def test_a_build_suspended_after_confirmation_cannot_publish_under_a_superseded_target() -> (
    None
):
    tenant = uuid4()
    routed = _routed(_ConfirmsThenSuspends, tenant)
    guard = _guard(MagicMock())
    await routed.startup(transport_guard=guard)
    routed.proceed.set()
    superseded_target = routed.leg_target

    build = asyncio.create_task(routed._get_client())
    await routed.confirmed.wait()

    await routed.adopt_transport(transport_guard=guard, transport_target="t:replacement")
    routed.release.set()
    client = await build

    assert client.target == "t:replacement", "published a client built under the superseded target"
    assert client.target != superseded_target
    assert routed._peek_client(tenant) is client
    assert len(routed.created) == 2
    assert routed.created[0].closed is True


async def test_an_adoption_eviction_keeps_a_client_confirmed_under_the_new_guard() -> None:
    cached_tenant, building_tenant = uuid4(), uuid4()
    current = [cached_tenant]
    routed = _routed(_ConfirmsThenSuspends, building_tenant, transport_target=f"t:{uuid4().hex[:6]}")
    assert isinstance(routed, _ConfirmsThenSuspends)
    routed.tenant_provider = lambda: current[0]
    original = _guard(MagicMock())
    replacement = _guard(MagicMock())
    await routed.startup(transport_guard=original)
    routed.proceed.set()
    routed.release.set()

    cached = await routed._get_client()

    # A slow disposal holds the adoption's eviction open while the in-flight build resumes.
    routed.proceed = asyncio.Event()
    routed.building = asyncio.Event()
    routed.confirmed = asyncio.Event()
    routed.release = asyncio.Event()
    close_gate = asyncio.Event()
    routed.created[-1].close_gate = close_gate
    current[0] = building_tenant

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    adopt = asyncio.create_task(routed.adopt_transport(transport_guard=replacement))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    routed.proceed.set()
    await routed.confirmed.wait()
    routed.release.set()
    resumed = await build

    close_gate.set()
    await adopt

    assert cached.closed is True
    assert resumed.closed is False
    assert routed._peek_client(building_tenant) is resumed
    assert routed._sources[id(resumed)][0] is replacement


# ....................... #


class _YieldingLock:
    """Delegates to the registry lock, yielding once after acquisition on demand.

    Models an acquisition that suspends behind waiters between a create's return and the
    cache insertion, so a guard replacement can land in that window.
    """

    def __init__(self, real: asyncio.Lock, yield_once: list[bool]) -> None:
        self._real = real
        self._yield_once = yield_once

    async def __aenter__(self) -> "_YieldingLock":
        await self._real.acquire()

        if self._yield_once[0]:
            self._yield_once[0] = False
            await asyncio.sleep(0)

        return self

    async def __aexit__(self, *exc: Any) -> None:
        self._real.release()


async def test_a_publishable_value_is_rechecked_inside_the_insert_lock() -> None:
    from forze.base.primitives import SimpleLruRegistry

    token = ["old"]
    tokens: dict[str, str] = {}
    first_created = asyncio.Event()
    yield_once = [False]
    disposed: list[str] = []
    calls = 0

    async def create(key: str) -> str:
        nonlocal calls
        calls += 1
        value = f"v-{calls}"
        tokens[value] = token[0]

        if calls == 1:
            yield_once[0] = True
            first_created.set()

        return value

    async def dispose(value: str) -> None:
        disposed.append(value)

    reg: SimpleLruRegistry[str, str] = SimpleLruRegistry(
        max_entries=4,
        create=create,
        dispose=dispose,
        publishable=lambda value: tokens[value] == token[0],
    )
    reg._lock = _YieldingLock(reg._lock, yield_once)  # type: ignore[assignment]

    async def replace_guard() -> None:
        await first_created.wait()
        token[0] = "new"

    flipper = asyncio.create_task(replace_guard())

    result = await reg.get_or_create("x")

    await flipper
    assert result == "v-2"
    assert disposed == ["v-1"]
    assert reg.peek("x") == "v-2"


async def test_a_guarded_publishable_value_is_rechecked_inside_the_insert_lock() -> None:
    from forze.base.primitives import GuardedLruRegistry

    token = ["old"]
    tokens: dict[str, str] = {}
    first_created = asyncio.Event()
    yield_once = [False]
    disposed: list[str] = []
    calls = 0

    async def create(key: str) -> str:
        nonlocal calls
        calls += 1
        value = f"v-{calls}"
        tokens[value] = token[0]

        if calls == 1:
            yield_once[0] = True
            first_created.set()

        return value

    async def dispose(value: str) -> None:
        disposed.append(value)

    reg: GuardedLruRegistry[str, str] = GuardedLruRegistry(
        max_entries=4,
        create=create,
        dispose=dispose,
        publishable=lambda value: tokens[value] == token[0],
    )
    reg._registry_lock = _YieldingLock(reg._registry_lock, yield_once)  # type: ignore[assignment]

    async def replace_guard() -> None:
        await first_created.wait()
        token[0] = "new"

    flipper = asyncio.create_task(replace_guard())

    async with reg.use("x") as result:
        pass

    await flipper
    assert result == "v-2"
    assert disposed == ["v-1"]
    assert reg.peek("x") == "v-2"


async def test_an_older_eviction_sweep_keeps_a_client_confirmed_under_a_newer_token() -> None:
    from forze.application.contracts.tenancy import TenantClientRegistry

    token = [1]
    tokens: dict[int, int] = {}
    first, second = uuid4(), uuid4()
    dispose_gate = asyncio.Event()
    build_gate = asyncio.Event()
    disposed: list[Any] = []

    class _C:
        def __init__(self, tag: str) -> None:
            self.tag = tag

    async def create(tenant_id: UUID) -> object:
        client = _C("a" if tenant_id == first else "b")

        if tenant_id == second:
            await build_gate.wait()

        tokens[id(client)] = token[0]

        return client

    async def dispose(client: Any) -> None:
        disposed.append(client)

        if client.tag == "a":
            await dispose_gate.wait()

    registry: TenantClientRegistry[object, str] = TenantClientRegistry(
        max_entries=4,
        create=create,
        dispose=dispose,
        current_token=lambda: token[0],
        token_of=lambda client: tokens.get(id(client)),
    )
    await registry.startup()
    registry.set_fingerprint(first, "fp-a")
    first_client = await registry.get(first)
    assert tokens[id(first_client)] == 1

    # Replacement A advances the generation and starts a sweep that pauses closing first.
    token[0] = 2
    registry.set_fingerprint(second, "fp-b")
    second_build = asyncio.create_task(registry.get(second))
    await asyncio.sleep(0)
    sweep = asyncio.create_task(registry.evict_all())
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    # Replacement B advances again and the second tenant finishes building under token 3.
    token[0] = 3
    build_gate.set()
    second_client = await second_build
    dispose_gate.set()
    await sweep

    assert second_client not in disposed
    assert registry.peek(second) is second_client
