"""A routed Kafka client replaced mid-build rebinds its inner guard before consumer admission (#1184 §6)."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from forze.application.contracts.transport import (
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze_kafka.kernel.client import KafkaClient, KafkaConfig, RoutedKafkaClient
from forze_kafka.kernel.client import client as client_module

# ----------------------- #


class _Recorder:
    built: list[str] = []

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.built.append(type(self).__name__)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def subscribe(self, **kwargs: Any) -> None:
        return None


class _Producer(_Recorder): ...


class _Admin(_Recorder): ...


class _Consumer(_Recorder): ...


class _Admits:
    """Evidence double recording each admission's leg and tenant."""

    def __init__(self) -> None:
        self.admitted_legs: list[tuple[TransportLeg, Any]] = []

    def admitted(self, leg: TransportLeg, policy: Any, **kwargs: Any) -> bool:
        self.admitted_legs.append((leg, kwargs.get("tenant")))
        return True

    def strict_groups(self, target: str) -> None:
        return None

    def holds(self, owner: Any, leg: TransportLeg) -> bool:
        return True

    def forget(self, owner: Any) -> None:
        return None

    def shortfall(self, *args: Any, **kwargs: Any) -> None:
        return None


@pytest.fixture
def built(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    monkeypatch.setattr(_Recorder, "built", [])
    monkeypatch.setattr(client_module, "AIOKafkaProducer", _Producer)
    monkeypatch.setattr(client_module, "AIOKafkaAdminClient", _Admin)
    monkeypatch.setattr(client_module, "AIOKafkaConsumer", _Consumer)

    return _Recorder.built


async def test_a_mid_build_guard_replacement_rebinds_consumer_admission(
    built: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    building = asyncio.Event()
    proceed = asyncio.Event()
    original_initialize = KafkaClient.initialize

    async def paused_initialize(self: KafkaClient, *args: Any, **kwargs: Any) -> None:
        await original_initialize(self, *args, **kwargs)
        building.set()
        await proceed.wait()

    monkeypatch.setattr(KafkaClient, "initialize", paused_initialize)

    tenant = uuid4()
    secrets = MagicMock()
    secrets.resolve_str = AsyncMock(return_value="broker.example:9092")
    routed = RoutedKafkaClient(
        secrets=secrets,
        secret_ref_for_tenant=lambda _t: MagicMock(),
        tenant_provider=lambda: tenant,
        connection_config=KafkaConfig(),
    )
    old_evidence = _Admits()
    new_evidence = _Admits()
    original = TransportGuard(
        policy=TransportPolicy(ca_file="/etc/ssl/ca.pem"), evidence=old_evidence
    )
    replacement = TransportGuard(
        policy=TransportPolicy(ca_file="/etc/ssl/ca.pem"), evidence=new_evidence
    )
    await routed.startup(transport_guard=original)

    build = asyncio.create_task(routed._get_client())
    await building.wait()
    await routed.adopt_transport(
        transport_guard=replacement, transport_target="forze_kafka:replacement"
    )
    monkeypatch.setattr(KafkaClient, "initialize", original_initialize)
    proceed.set()
    client = await build

    old_evidence.admitted_legs.clear()
    new_evidence.admitted_legs.clear()
    await client.new_transient_consumer()

    # The consumer is admitted under the successor guard, on the evolved leg.
    assert [leg.target for leg, _ in new_evidence.admitted_legs] == ["forze_kafka:replacement"]
    assert old_evidence.admitted_legs == []
    await client.close()
