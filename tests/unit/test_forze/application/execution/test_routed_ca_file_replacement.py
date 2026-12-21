"""Routed tenant clients replaced mid-build under a changed ``ca_file`` (issue #1185)."""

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
from forze.base.exceptions import CoreException


class _Client:
    def __init__(self, ca_file: str | None) -> None:
        self.ca_file = ca_file
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _Evidence:
    """Enough evidence surface for a non-strict guard, recording forgotten owners."""

    def __init__(self) -> None:
        self.forgotten: list[Any] = []

    def admitted(self, *args: Any, **kwargs: Any) -> bool:
        return True

    def strict_groups(self, target: str) -> None:
        return None

    def holds(self, owner: Any, leg: TransportLeg) -> bool:
        return True

    def forget(self, owner: Any) -> None:
        self.forgotten.append(owner)


@attrs.define(slots=True, kw_only=True)
class _Routed(RoutedTenantClientBase[_Client]):
    building: asyncio.Event = attrs.field(factory=asyncio.Event)
    proceed: asyncio.Event = attrs.field(factory=asyncio.Event)
    seen_ca_files: list[str | None] = attrs.field(factory=list)
    created: list[_Client] = attrs.field(factory=list)

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return "db.example:5432"

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        self._pool.set_fingerprint(tenant_id, "stable")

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
        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        self.seen_ca_files.append(guard.policy.ca_file)
        client = _Client(guard.policy.ca_file)
        self.created.append(client)
        self.building.set()
        await self.proceed.wait()

        return client


def _guard(ca_file: str | None) -> tuple[TransportGuard, _Evidence]:
    evidence = _Evidence()

    return (
        TransportGuard(
            policy=TransportPolicy(enforce=True, ca_file=ca_file),
            production=True,
            evidence=evidence,
        ),
        evidence,
    )


def _routed(tenant: UUID) -> _Routed:
    return _Routed(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant,
        transport_target=f"t:{uuid4().hex[:6]}",
    )


async def test_a_mid_build_replacement_with_a_different_ca_file_refuses_and_evicts() -> None:
    tenant = uuid4()
    routed = _routed(tenant)
    original, old_evidence = _guard("/etc/ssl/old-ca.pem")
    replacement, new_evidence = _guard("/etc/ssl/new-ca.pem")
    await routed.startup(transport_guard=original)

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(transport_guard=replacement)
    routed.proceed.set()

    with pytest.raises(CoreException) as caught:
        await build

    assert caught.value.code == "core.transport.refused"
    assert routed._peek_client(tenant) is None
    assert routed.created[0].closed is True
    assert old_evidence.forgotten
    assert new_evidence.forgotten

    client = await routed._get_client()

    assert routed._peek_client(tenant) is client
    assert client is routed.created[1]
    assert client.ca_file == "/etc/ssl/new-ca.pem"
    assert routed.seen_ca_files == ["/etc/ssl/old-ca.pem", "/etc/ssl/new-ca.pem"]
    held = routed._sources[id(client)]
    assert held[0] is replacement


async def test_a_mid_build_replacement_with_the_same_ca_file_re_admits() -> None:
    tenant = uuid4()
    routed = _routed(tenant)
    original, _ = _guard("/etc/ssl/ca.pem")
    replacement, _ = _guard("/etc/ssl/ca.pem")
    await routed.startup(transport_guard=original)

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(transport_guard=replacement)
    routed.proceed.set()
    client = await build

    assert routed._peek_client(tenant) is client
    assert client.closed is False
    assert client.ca_file == "/etc/ssl/ca.pem"
    held = routed._sources[id(client)]
    assert held[0] is replacement
