"""Regressions for delayed guard adoption racing lifecycle changes in ``HttpClient``."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest

from forze.application.contracts.transport import DEFAULT_TRANSPORT_GUARD, TransportGuard
from forze_http.kernel.client.client import HttpClient

pytestmark = [pytest.mark.unit, pytest.mark.asyncio]


def _ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, request=request)


class _BlockingTransport(httpx.MockTransport):
    def __init__(self, entered: asyncio.Event, release: asyncio.Event) -> None:
        super().__init__(_ok)
        self._entered = entered
        self._release = release

    async def aclose(self) -> None:
        self._entered.set()
        await self._release.wait()


class _RecordingEvidence:
    def __init__(self) -> None:
        self.forgotten: list[Any] = []
        self.admitted_targets: list[str] = []

    def strict_groups(self, target: str) -> tuple[str, ...] | None:
        return None

    def admitted(
        self,
        leg: Any,
        transport: Any,
        *,
        tenant: Any = None,
        context: Any = None,
        refusing: bool = False,
        alternative: bool = False,
    ) -> bool:
        self.admitted_targets.append(leg.target)

        return True

    def forget(self, owner: Any) -> None:
        self.forgotten.append(owner)

    def forget_admitted(self, owner: Any) -> None:
        self.forgotten.append(owner)


async def test_a_stale_delayed_adopt_does_not_retire_successor_evidence() -> None:
    client = HttpClient()
    await client.initialize("http://first.example")
    entered, release = asyncio.Event(), asyncio.Event()
    stale_evidence = _RecordingEvidence()
    successor_evidence = _RecordingEvidence()
    stale_guard = TransportGuard(evidence=stale_evidence)
    successor_guard = TransportGuard(evidence=successor_evidence)

    task = asyncio.create_task(
        client.initialize(
            transport=_BlockingTransport(entered, release),
            transport_guard=stale_guard,
        )
    )

    try:
        await entered.wait()

        # A later guard is adopted while the delayed adopt's unused transport is closing.
        client.admit_service(
            "http://second.example",
            target="http_service:second",
            transport_guard=successor_guard,
        )
        release.set()
        await task

        assert successor_evidence.forgotten == []
        assert client._HttpClient__guard is successor_guard

    finally:
        release.set()

        if not task.done():
            await task

        await client.close()


async def test_a_delayed_adopt_does_not_admit_services_on_a_closed_client() -> None:
    client = HttpClient()
    await client.initialize("http://first.example")
    client.admit_service("http://svc.example", target="http_service:svc")
    entered, release = asyncio.Event(), asyncio.Event()
    evidence = _RecordingEvidence()
    guard = TransportGuard(evidence=evidence)

    task = asyncio.create_task(
        client.initialize(
            transport=_BlockingTransport(entered, release),
            transport_guard=guard,
        )
    )

    try:
        await entered.wait()
        await client.close()
        release.set()
        await task

        assert evidence.admitted_targets == []
        assert client._HttpClient__guard is DEFAULT_TRANSPORT_GUARD

    finally:
        release.set()

        if not task.done():
            await task

        await client.close()


async def test_a_delayed_adopt_started_during_aclose_does_not_admit_on_the_closed_client() -> (
    None
):
    client = HttpClient()
    await client.initialize("http://first.example")
    client.admit_service("http://svc.example", target="http_service:svc")
    close_entered, close_release = asyncio.Event(), asyncio.Event()
    client._require_client()._transport = _BlockingTransport(close_entered, close_release)
    closing = asyncio.create_task(client.aclose())
    adopt_entered, adopt_release = asyncio.Event(), asyncio.Event()
    evidence = _RecordingEvidence()
    guard = TransportGuard(evidence=evidence)
    adopter: asyncio.Task[None] | None = None

    try:
        await close_entered.wait()

        # Starts after aclose bumped its generation but before it clears the client.
        adopter = asyncio.create_task(
            client.initialize(
                transport=_BlockingTransport(adopt_entered, adopt_release),
                transport_guard=guard,
            )
        )
        await adopt_entered.wait()
        close_release.set()
        await closing
        adopt_release.set()
        await adopter

        assert client._HttpClient__client is None
        assert evidence.admitted_targets == []
        assert client._HttpClient__guard is DEFAULT_TRANSPORT_GUARD

    finally:
        close_release.set()
        adopt_release.set()

        if not closing.done():
            await closing

        if adopter is not None and not adopter.done():
            await adopter

        await client.aclose()
