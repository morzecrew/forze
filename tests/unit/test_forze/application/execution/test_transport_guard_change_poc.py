"""Proof for PR #1182 finding 1: a client built on an old floor is not cached under a new one."""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.tenancy.routed_client_base import RoutedTenantClientBase
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    FLOOR_BELOW,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze.base.exceptions import CoreException

# ----------------------- #


class _Client:
    def __init__(self, floor: TlsFloor) -> None:
        self.floor = floor

    async def close(self) -> None:
        return None


@attrs.define(slots=True, kw_only=True)
class _FloorRouted(RoutedTenantClientBase[_Client]):
    building: asyncio.Event = attrs.field(factory=asyncio.Event)
    proceed: asyncio.Event = attrs.field(factory=asyncio.Event)
    disposed: list[_Client] = attrs.field(factory=list[_Client])
    built_floors: list[TlsFloor] = attrs.field(factory=list[TlsFloor])

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return "amqps://broker.example"

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        self._pool.set_fingerprint(tenant_id, "broker.example")

    def transport_leg(self, creds: str) -> TransportLeg:
        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        policy = guard.policy

        return TransportLeg(
            target=self.leg_target,
            kind="broker",
            host="broker.example",
            channel="tcp",
            encrypted=True,
            verifies_chain=True,
            verifies_hostname=True,
            min_tls=policy.min_tls if policy.asks_for_context else TlsFloor.TLS1_2,
            stack="python-ssl",
            policy_context=policy.asks_for_context,
            accepts_context=True,
        )

    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        policy = guard.policy
        floor = policy.min_tls if policy.asks_for_context else TlsFloor.TLS1_2
        self.built_floors.append(floor)
        self.building.set()
        await self.proceed.wait()

        return _Client(floor)

    async def _dispose_client(self, client: _Client) -> None:
        self.disposed.append(client)
        await client.close()


async def test_a_client_built_under_an_earlier_floor_is_not_cached_under_a_later_one() -> None:
    tenant = [uuid4()]
    routed = _FloorRouted(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    await routed.startup()

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()

    # The enforcing TLS 1.3 guard is adopted while the connection is being built on the
    # report-only guard's TLS 1.2 connection.
    await routed.adopt_transport(
        transport_guard=TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3),
            production=True,
        )
    )
    routed.proceed.set()

    with pytest.raises(CoreException) as caught:
        await build

    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details["rules"] == [FLOOR_BELOW]
    assert routed.built_floors == [TlsFloor.TLS1_2]
    assert routed._peek_client(tenant[0]) is None
    assert len(routed.disposed) == 1

    # Nothing below the new floor was cached; the next access builds on the new guard.
    client = await routed._get_client()

    assert routed._peek_client(tenant[0]) is client
    assert client.floor is TlsFloor.TLS1_3


class _OwnTargetRouted(_FloorRouted):
    def transport_leg(self, creds: str) -> TransportLeg:
        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        policy = guard.policy

        return TransportLeg(
            target=f"{self.leg_target}:leg",
            kind="broker",
            host="broker.example",
            channel="tcp",
            encrypted=True,
            verifies_chain=True,
            verifies_hostname=True,
            min_tls=policy.min_tls if policy.asks_for_context else TlsFloor.TLS1_2,
            stack="python-ssl",
            policy_context=policy.asks_for_context,
            accepts_context=True,
        )


async def test_a_guard_only_replacement_preserves_an_adapter_leg_target() -> None:
    tenant = [uuid4()]
    pool_target = f"t:{uuid4().hex[:6]}"
    routed = _OwnTargetRouted(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=pool_target,
    )
    await routed.startup()

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(
        transport_guard=TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3),
            production=True,
            exempt=frozenset({pool_target}),
        )
    )
    routed.proceed.set()

    with pytest.raises(CoreException) as caught:
        await build

    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details == {"target": f"{pool_target}:leg", "rules": [FLOOR_BELOW]}
    assert routed._peek_client(tenant[0]) is None
