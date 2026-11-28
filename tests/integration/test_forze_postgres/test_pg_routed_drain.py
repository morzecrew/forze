"""A routed client's scope keeps its tenant client while another tenant evicts it.

With one cached tenant, a second tenant's first call evicts the first tenant's client. A
scope still open on it (a transaction, a bound connection, a detached scope, a session lock)
keeps the client until the scope exits, and its nested routed calls run on that same client.
A caller from outside the scope waits for the drain and gets the replacement.
"""

from __future__ import annotations

import asyncio
import contextvars
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from forze.application.contracts.secrets import SecretRef
from forze_postgres.kernel.client import PostgresClient, PostgresConfig, RoutedPostgresClient

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

_A = UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
_B = UUID("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

_TENANT: contextvars.ContextVar[UUID | None] = contextvars.ContextVar("tenant", default=None)

_NESTED_WITHIN = 5.0
"""Seconds a nested call may take; past it, it is waiting on its own scope."""


class _Secrets:
    def __init__(self, dsns: dict[UUID, str]) -> None:
        self.dsns = dsns

    async def resolve_str(self, ref: SecretRef) -> str:
        return self.dsns[UUID(ref.path.split("/")[1])]

    async def exists(self, ref: SecretRef) -> bool:
        return UUID(ref.path.split("/")[1]) in self.dsns


@pytest_asyncio.fixture
async def routed(postgres_container) -> AsyncIterator[RoutedPostgresClient]:
    url = postgres_container.get_connection_url().replace("postgresql+psycopg://", "postgresql://")
    # Two DSNs, so the two tenants hold two clients and the second evicts the first.
    client = RoutedPostgresClient(
        secrets=_Secrets({_A: f"{url}?application_name=a", _B: f"{url}?application_name=b"}),  # type: ignore[arg-type]
        secret_ref_for_tenant=lambda tenant: SecretRef(path=f"tenants/{tenant}/dsn"),
        tenant_provider=_TENANT.get,
        max_cached_tenants=1,
        pool_config=PostgresConfig(min_size=1, max_size=3),
    )
    await client.startup()

    yield client

    await client.close()


async def _as(tenant: UUID, routed: RoutedPostgresClient) -> PostgresClient:
    """Touch *tenant*'s client from a fresh context, as an unrelated request would."""

    async def run() -> PostgresClient:
        _TENANT.set(tenant)
        await routed.execute("SELECT 1")

        async with routed.client_scope() as inner:
            return inner

    return await asyncio.create_task(run(), context=contextvars.Context())


type ScopeFactory = Callable[[RoutedPostgresClient], AbstractAsyncContextManager[object]]

_SCOPES: dict[str, ScopeFactory] = {
    "transaction": lambda routed: routed.transaction(),
    "bound_connection": lambda routed: routed.bound_connection(),
    "detached": lambda routed: routed.detached(),
    "advisory_session_lock": lambda routed: routed.advisory_session_lock(uuid4().int >> 65),
}


# ....................... #


@pytest.mark.parametrize("scope", list(_SCOPES), ids=list(_SCOPES))
async def test_a_nested_call_runs_on_the_scope_s_client_while_it_drains(
    routed: RoutedPostgresClient, scope: str
) -> None:
    _TENANT.set(_A)

    async with _SCOPES[scope](routed):
        async with routed.client_scope() as held:
            pass

        await _as(_B, routed)  # evicts A's client, which drains while this scope holds it

        await asyncio.wait_for(routed.execute("SELECT 1"), timeout=_NESTED_WITHIN)

        async with routed.client_scope() as nested:
            assert nested is held


async def test_a_caller_outside_the_scope_gets_the_replacement(
    routed: RoutedPostgresClient,
) -> None:
    _TENANT.set(_A)

    async with routed.transaction():
        async with routed.client_scope() as held:
            pass

        await _as(_B, routed)
        outside = asyncio.create_task(_as(_A, routed), context=contextvars.Context())
        await asyncio.sleep(0.2)

        assert not outside.done(), "a new caller must wait for the drain"

    replacement = await asyncio.wait_for(outside, timeout=_NESTED_WITHIN)

    assert replacement is not held


async def test_a_transaction_stays_visible_while_its_client_drains(
    routed: RoutedPostgresClient,
) -> None:
    _TENANT.set(_A)

    async with routed.transaction():
        await _as(_B, routed)

        # Procedures and SET LOCAL read this to decide whether to restore their settings.
        assert routed.is_in_transaction() is True
        routed.require_transaction()
