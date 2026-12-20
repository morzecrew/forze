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
