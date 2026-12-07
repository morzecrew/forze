"""Tests for HttpDepsModule wiring."""

from typing import Any
from uuid import UUID

import attrs
import httpx
import pytest
from pydantic import BaseModel

from forze.application.contracts.deps import Deps
from forze.application.contracts.http import HttpServiceDepKey
from forze.application.contracts.secrets import SecretRef, SecretsDepKey
from forze.application.contracts.tenancy.value_objects import TenantIdentity
from forze.application.execution import (
    ExecutionContext,
    ExecutionRuntime,
    ProductionPosture,
    build_runtime,
)
from forze.application.integrations.http import build_http_service_spec
from forze.application.integrations.http.descriptors import BaseHttpIntegration, async_http_op
from forze_http import http_lifecycle_step
from forze_http.execution.deps.configs import HttpServiceConfig
from forze_http.execution.deps.keys import HttpClientDepKey
from forze_http.execution.deps.module import HttpDepsModule
from forze_http.kernel.client import HttpClient, RoutedHttpClient

# ----------------------- #

TENANT_ID = UUID("00000000-0000-0000-0000-000000000001")


def test_deps_module_registers_routes() -> None:
    client = HttpClient()
    module = HttpDepsModule(
        client=client,
        services={
            "demo": HttpServiceConfig(base_url="https://example.com"),
        },
    )

    deps = module()
    routed = deps.routed_deps or {}

    assert HttpServiceDepKey in routed
    assert "demo" in routed[HttpServiceDepKey]
    plain = deps.plain_deps or {}
    assert HttpClientDepKey in plain


# ....................... #


class _Pong(BaseModel):
    ok: bool


class _Ping(BaseHttpIntegration):
    ping = async_http_op(request=None, response=_Pong, method="GET", path="/ping")


_SPEC = build_http_service_spec(_Ping, name="ping")


class _TenantSecrets:
    async def resolve_str(self, ref: SecretRef) -> str:
        return '{"base_url": "https://tenant.example"}'

    async def exists(self, ref: SecretRef) -> bool:
        return True


class _Settings(BaseModel):
    pass


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every URL a client sends to, answered in process."""

    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(200, json={"ok": True})

    initialize = HttpClient.initialize

    async def in_process(self: HttpClient, *args: Any, **kwargs: Any) -> None:
        await initialize(self, *args, transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(HttpClient, "initialize", in_process)

    return seen


def _runtime(*names: str) -> ExecutionRuntime:
    module = HttpDepsModule(
        client=HttpClient(),
        services={
            name: HttpServiceConfig(
                tenant_aware=True,
                secret_ref_for_tenant={TENANT_ID: SecretRef(path=f"tenants/{name}")},
            )
            for name in names or ("ping",)
        },
    )

    return build_runtime(
        module,
        deps=Deps.plain({SecretsDepKey: _TenantSecrets()}),
        lifecycle_steps=http_lifecycle_step(),
    )


def _under_another_guard(runtime: ExecutionRuntime) -> ExecutionRuntime:
    """A runtime over the same deps, whose posture binds a guard of its own."""

    return attrs.evolve(runtime, posture=ProductionPosture(settings=_Settings()))


async def _ping(runtime: ExecutionRuntime) -> RoutedHttpClient:
    ctx = runtime.get_context()

    with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=TENANT_ID)):
        service = ctx.http.service(_SPEC)
        assert (await service.invoke("ping")).ok is True

    assert isinstance(service.client, RoutedHttpClient)

    return service.client


def _client(runtime: ExecutionRuntime, spec: Any) -> RoutedHttpClient:
    client = runtime.get_context().http.service(spec).client
    assert isinstance(client, RoutedHttpClient)

    return client


class TestTenantServiceLifecycle:
    """The client a service's ``secret_ref_for_tenant`` builds starts and closes with the
    runtime, never by hand."""

    async def test_the_first_call_succeeds(self, served: list[str]) -> None:
        runtime = _runtime()

        async with runtime.scope():
            await _ping(runtime)

        assert served == ["https://tenant.example/ping"]

    async def test_a_runtime_started_later_under_another_guard_gets_a_client_that_works(
        self, served: list[str]
    ) -> None:
        first = _runtime()
        second = _under_another_guard(first)

        async with first.scope():
            first_client = await _ping(first)

            async with second.scope():
                second_client = await _ping(second)

        assert second_client is not first_client
        assert second_client.transport_guard is not first_client.transport_guard
        assert served == ["https://tenant.example/ping"] * 2

    async def test_shutdown_closes_the_client_of_every_guard(self, served: list[str]) -> None:
        first = _runtime()
        second = _under_another_guard(first)

        async with first.scope():
            first_client = await _ping(first)

            async with second.scope():
                second_client = await _ping(second)

            assert second_client.pool_stats().size == 0
            # The other runtime's shutdown leaves this one's client open.
            assert await _ping(first) is first_client

        assert first_client.pool_stats().size == 0
        assert first_client.pool_stats().disposed == 1
        assert second_client.pool_stats().disposed == 1

    async def test_a_service_resolved_before_the_runtime_starts_serves_the_runtime_s_tenant(
        self, served: list[str]
    ) -> None:
        runtime = _runtime()
        # A wiring check resolves the service in a throwaway context before the runtime starts.
        ExecutionContext(deps=runtime.scope_deps.resolve()).http.service(_SPEC)

        async with runtime.scope():
            await _ping(runtime)

        assert served == ["https://tenant.example/ping"]

    async def test_a_runtime_under_the_same_guard_keeps_its_client_through_the_other_s_shutdown(
        self, served: list[str]
    ) -> None:
        first = _runtime()
        second = attrs.evolve(first)

        async with first.scope():
            first_client = await _ping(first)

            async with second.scope():
                second_client = await _ping(second)

            assert await _ping(first) is first_client

        assert second_client is not first_client
        assert served == ["https://tenant.example/ping"] * 3

    async def test_a_client_that_fails_to_close_leaves_no_other_open(
        self, served: list[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        runtime = _runtime("a", "ping")
        close = RoutedHttpClient.close
        failing: list[RoutedHttpClient] = []

        async def close_or_fail(self: RoutedHttpClient) -> None:
            await close(self)

            if self in failing:
                raise RuntimeError("close failed")

        monkeypatch.setattr(RoutedHttpClient, "close", close_or_fail)

        async with runtime.scope():
            failing.append(_client(runtime, build_http_service_spec(_Ping, name="a")))
            client = await _ping(runtime)

        assert client.pool_stats().disposed == 1
