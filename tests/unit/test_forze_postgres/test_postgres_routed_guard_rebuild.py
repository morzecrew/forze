"""A routed Postgres client replaced mid-build rebuilds its pool under the successor guard (#1184 §6)."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.transport import TransportGuard, TransportPolicy
from forze_postgres.kernel.client import RoutedPostgresClient
from forze_postgres.kernel.client import routed_client as routed_module


class _FakePostgresClient:
    instances: list["_FakePostgresClient"] = []
    building: asyncio.Event
    proceed: asyncio.Event

    def __init__(self) -> None:
        self.guard: TransportGuard | None = None
        self.closed = False
        self.initialize_calls = 0
        type(self).instances.append(self)

    async def initialize(
        self,
        dsn: Any,
        *,
        config: Any = None,
        acquire_timeout: Any = None,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "",
    ) -> None:
        self.initialize_calls += 1
        self.guard = transport_guard

        if self.initialize_calls == 1:
            self.building.set()
            await self.proceed.wait()

    async def close(self) -> None:
        self.closed = True


async def test_a_same_ca_mid_build_replacement_rebuilds_the_postgres_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _FakePostgresClient.instances = []
    _FakePostgresClient.building = asyncio.Event()
    _FakePostgresClient.proceed = asyncio.Event()
    monkeypatch.setattr(routed_module, "PostgresClient", _FakePostgresClient)

    tenant = uuid4()
    secrets = MagicMock()
    secrets.resolve_str = AsyncMock(return_value="host=db.example sslmode=verify-full")
    routed = RoutedPostgresClient(
        secrets=secrets,
        secret_ref_for_tenant=lambda _t: MagicMock(),
        tenant_provider=lambda: tenant,
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    original = TransportGuard(policy=TransportPolicy(ca_file="/etc/ssl/ca.pem"))
    replacement = TransportGuard(policy=TransportPolicy(ca_file="/etc/ssl/ca.pem"))
    await routed.startup(transport_guard=original)

    async def _use() -> Any:
        async with routed.client_scope() as client:
            return client

    build = asyncio.create_task(_use())
    await _FakePostgresClient.building.wait()
    await routed.adopt_transport(transport_guard=replacement)
    _FakePostgresClient.proceed.set()
    client = await build

    assert len(_FakePostgresClient.instances) == 2
    first, second = _FakePostgresClient.instances
    assert client is second
    assert routed._peek_client(tenant) is second
    assert first.closed is True
    assert first.guard is original
    assert second.guard is replacement
    assert routed._sources[id(second)][0] is replacement
    await routed.close()
    assert second.closed is True
