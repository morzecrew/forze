"""Proof that an equal strict guard replacing the original mid-build admits a valid client."""

from __future__ import annotations

import asyncio
import ssl
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
)
from forze.application.contracts.tenancy.routed_client_base import RoutedTenantClientBase
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.contracts.transport import (
    guard as guard_module,
)
from forze.application.contracts.transport import (
    kex as kex_module,
)
from forze.application.contracts.transport import (
    policy as policy_module,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow


class _Client:
    def __init__(self, context: ssl.SSLContext) -> None:
        self.context = context

    async def close(self) -> None:
        return None


@attrs.define(slots=True, kw_only=True)
class _StrictRouted(RoutedTenantClientBase[_Client]):
    building: asyncio.Event = attrs.field(factory=asyncio.Event)
    proceed: asyncio.Event = attrs.field(factory=asyncio.Event)

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return "broker.example:9093"

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        self._pool.set_fingerprint(tenant_id, "broker.example")

    def transport_leg(self, creds: str) -> TransportLeg:
        return TransportLeg(
            target=self.leg_target,
            kind="broker",
            host="broker.example",
            port=9093,
            channel="tcp",
            encrypted=True,
            verifies_chain=True,
            verifies_hostname=True,
            min_tls=TlsFloor.TLS1_2,
            stack="python-ssl",
            policy_context=True,
            accepts_context=True,
        )

    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        context = guard.policy_for(self.leg_target).client_context(
            driver_default=ssl.create_default_context
        )
        guard.admit(self.transport_leg(creds), context=context)
        self.building.set()
        await self.proceed.wait()

        return _Client(context)


def _strict_guard(suite: str = "x25519mlkem768") -> TransportGuard:
    requirement = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId(suite)}),
    )

    return TransportGuard(
        policy=TransportPolicy(enforce=True),
        production=True,
        evidence=TransportEvidence(
            ledger=InMemoryCryptoEvidenceLedger(),
            policy=CryptoPolicy(name="app/1", requirements=(requirement,), mode="enforce"),
        ),
    )


def _fake_kex(monkeypatch: Any) -> None:
    monkeypatch.setattr(guard_module, "kex_capable", lambda: True)
    monkeypatch.setattr(evidence_module, "kex_capable", lambda: True)
    monkeypatch.setattr(policy_module, "openssl_groups", lambda suites: ":".join(suites))

    def hold(context: ssl.SSLContext, suites: Any) -> None:
        kex_module._HELD[context] = tuple(suites)
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.options |= ssl.OP_NO_TICKET

    monkeypatch.setattr(policy_module, "hold", hold)
    monkeypatch.setattr(
        evidence_module,
        "_probe_within",
        lambda *args, **kwargs: evidence_module.KexObservation(
            verification="passed",
            observed_at=utcnow(),
            negotiated="x25519mlkem768",
        ),
    )
    monkeypatch.setattr(
        evidence_module,
        "probe_handshake",
        lambda *args, **kwargs: evidence_module.KexObservation(
            verification="passed",
            observed_at=utcnow(),
            negotiated="x25519mlkem768",
        ),
    )


async def test_an_equal_strict_guard_replacing_the_original_mid_build_admits(
    monkeypatch: Any,
) -> None:
    _fake_kex(monkeypatch)
    tenant = [uuid4()]
    routed = _StrictRouted(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    original, replacement = _strict_guard(), _strict_guard()
    await routed.startup(transport_guard=original)

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(transport_guard=replacement)
    routed.proceed.set()
    client = await build

    assert routed._peek_client(tenant[0]) is client
    held = routed._sources[id(client)]
    assert held[0] is replacement


class _ExplodingEvidence:
    def strict_groups(self, target: str) -> tuple[str, ...]:
        return ("x25519mlkem768",)

    def admitted(self, *args: Any, **kwargs: Any) -> bool:
        raise RuntimeError("evidence exploded")

    def forget(self, owner: Any) -> None:
        return None


class _NoHoldEvidence:
    def strict_groups(self, target: str) -> tuple[str, ...]:
        return ("x25519mlkem768",)

    def admitted(self, *args: Any, **kwargs: Any) -> bool:
        return True

    def holds(self, owner: Any, leg: TransportLeg) -> bool:
        return False

    def forget(self, owner: Any) -> None:
        return None


class _FailsDispose(_StrictRouted):
    async def _dispose_client(self, client: _Client) -> None:
        raise RuntimeError("close failed")


class _FailsConfirm(_StrictRouted):
    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        self.proceed.set()

        return await super().initialize_client(tenant_id, creds)

    def _admitted_legs(
        self, client: _Client, legs: tuple[TransportLeg, ...]
    ) -> tuple[TransportLeg, ...]:
        return (attrs.evolve(legs[0], host="other.example"),)

    async def _dispose_client(self, client: _Client) -> None:
        raise RuntimeError("close failed")


@attrs.define(slots=True, kw_only=True)
class _UnjudgedRouted(RoutedTenantClientBase[_Client]):
    building: asyncio.Event = attrs.field(factory=asyncio.Event)
    proceed: asyncio.Event = attrs.field(factory=asyncio.Event)

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return "broker.example:9093"

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        self._pool.set_fingerprint(tenant_id, "broker.example")

    async def initialize_client(self, tenant_id: UUID, creds: str) -> _Client:
        self.building.set()
        await self.proceed.wait()

        return _Client(ssl.create_default_context())


async def test_a_re_admit_refusal_closes_through_a_failing_dispose(
    monkeypatch: Any,
) -> None:
    _fake_kex(monkeypatch)
    tenant = [uuid4()]
    routed = _FailsDispose(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    await routed.startup(transport_guard=_strict_guard())

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(transport_guard=_strict_guard("secp384r1mlkem1024"))
    routed.proceed.set()

    with pytest.raises(Exception) as caught:
        await build

    assert getattr(caught.value, "code", None) == "core.transport.refused"
    assert routed._peek_client(tenant[0]) is None


async def test_a_non_refusal_re_admit_failure_propagates_without_warning(
    monkeypatch: Any,
) -> None:
    _fake_kex(monkeypatch)
    tenant = [uuid4()]
    routed = _StrictRouted(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    await routed.startup()

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(
        transport_guard=TransportGuard(
            policy=TransportPolicy(enforce=True),
            production=True,
            evidence=_ExplodingEvidence(),
        )
    )
    routed.proceed.set()

    with pytest.raises(RuntimeError, match="evidence exploded"):
        await build


async def test_an_unjudged_client_adopted_mid_build_judges_its_target(monkeypatch: Any) -> None:
    _fake_kex(monkeypatch)
    tenant = [uuid4()]
    routed = _UnjudgedRouted(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    await routed.startup()

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(transport_guard=TransportGuard())
    routed.proceed.set()
    client = await build

    assert routed._peek_client(tenant[0]) is client


def test_re_admit_legs_covers_missing_contexts_and_unheld_strict_source() -> None:
    routed = _StrictRouted(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: None,
        transport_target="t:target",
    )
    leg = routed.transport_leg("creds")

    routed._re_admit_legs((leg,), TransportGuard(), "t:other", ("owner",))

    unheld = TransportGuard(
        policy=TransportPolicy(enforce=True),
        production=True,
        evidence=_NoHoldEvidence(),
    )

    with pytest.raises(Exception) as caught:
        routed._re_admit_legs((leg,), unheld, "t:target", ("owner",), (None,))

    assert getattr(caught.value, "code", None) == "core.internal"


def _report_guard() -> TransportGuard:
    requirement = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
    )

    return TransportGuard(
        policy=TransportPolicy(enforce=False),
        production=True,
        evidence=TransportEvidence(
            ledger=InMemoryCryptoEvidenceLedger(),
            policy=CryptoPolicy(name="app/1", requirements=(requirement,), mode="report"),
        ),
    )


async def test_a_report_mode_probe_context_is_not_transferred_to_an_enforcing_guard(
    monkeypatch: Any,
) -> None:
    _fake_kex(monkeypatch)
    tenant = [uuid4()]
    routed = _StrictRouted(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    await routed.startup(transport_guard=_report_guard())

    build = asyncio.create_task(routed._get_client())
    await routed.building.wait()
    await routed.adopt_transport(transport_guard=_strict_guard())
    routed.proceed.set()

    with pytest.raises(CoreException) as caught:
        await build

    assert caught.value.code == "core.transport.refused"
    assert routed._peek_client(tenant[0]) is None


async def test_an_unconfirmed_leg_closes_through_a_failing_dispose(monkeypatch: Any) -> None:
    _fake_kex(monkeypatch)
    tenant = [uuid4()]
    routed = _FailsConfirm(
        secrets=MagicMock(),
        secret_ref_for_tenant={},
        tenant_provider=lambda: tenant[0],
        transport_target=f"t:{uuid4().hex[:6]}",
    )
    await routed.startup(transport_guard=_strict_guard())

    with pytest.raises(Exception) as caught:
        await routed._get_client()

    assert getattr(caught.value, "code", None) == "core.internal"
    assert routed._peek_client(tenant[0]) is None
