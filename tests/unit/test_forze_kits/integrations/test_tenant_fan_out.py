"""`for_each_tenant` and `each_tenant`: one pass per tenant, each bound, none stopping the rest."""

from __future__ import annotations

import asyncio
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.tenancy import TENANT_GLOBAL_REQUIRED_CODE, TenantIdentity
from forze.base.exceptions import CoreException, exc
from forze_kits.integrations.tenants import each_tenant, for_each_tenant
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.identity import MockTenantManagementPort
from tests.support.execution_context import context_from_deps

# ----------------------- #


def _ctx():  # type: ignore[no-untyped-def]
    return context_from_deps(MockDepsModule(state=MockState())())


class TestForEachTenant:
    async def test_each_tenant_runs_bound_and_returns_its_result(self) -> None:
        ctx = _ctx()
        tenants = [uuid4(), uuid4(), uuid4()]

        async def work(tenant: TenantIdentity) -> UUID | None:
            bound = ctx.inv_ctx.get_tenant()
            assert bound is not None and bound.tenant_id == tenant.tenant_id
            return tenant.tenant_id

        fan = await for_each_tenant(ctx, tenants, work)

        assert fan.results == {tenant: tenant for tenant in tenants}
        assert fan.failures == {}
        assert ctx.inv_ctx.get_tenant() is None

    async def test_a_failing_tenant_is_recorded_and_the_rest_still_run(self) -> None:
        ctx = _ctx()
        good, bad, last = uuid4(), uuid4(), uuid4()

        async def work(tenant: TenantIdentity) -> str:
            if tenant.tenant_id == bad:
                raise exc.configuration("This tenant's key is disabled")
            return "done"

        fan = await for_each_tenant(ctx, [good, bad, last], work, what="Lake maintenance")

        assert fan.results == {good: "done", last: "done"}
        assert list(fan.failures) == [bad]

    async def test_a_wiring_error_stops_the_pass(self) -> None:
        ctx = _ctx()
        seen: list[UUID] = []
        first, second = uuid4(), uuid4()

        async def work(tenant: TenantIdentity) -> None:
            seen.append(tenant.tenant_id)
            raise exc.configuration("Unbound", code=TENANT_GLOBAL_REQUIRED_CODE)

        with pytest.raises(CoreException) as caught:
            await for_each_tenant(ctx, [first, second], work)

        assert caught.value.code == TENANT_GLOBAL_REQUIRED_CODE
        assert seen == [first]

    async def test_concurrency_bounds_the_tenants_in_flight(self) -> None:
        ctx = _ctx()
        tenants = [uuid4() for _ in range(7)]
        running = peak = 0

        async def work(tenant: TenantIdentity) -> UUID:
            nonlocal running, peak
            running += 1
            peak = max(peak, running)
            await asyncio.sleep(0.01)
            bound = ctx.inv_ctx.get_tenant()
            running -= 1
            assert bound is not None
            return bound.tenant_id

        fan = await for_each_tenant(ctx, tenants, work, concurrency=3)

        assert peak == 3
        assert fan.results == {tenant: tenant for tenant in tenants}

    async def test_a_concurrent_wiring_error_is_raised_as_itself(self) -> None:
        ctx = _ctx()

        async def work(tenant: TenantIdentity) -> None:
            raise exc.configuration("Unbound", code=TENANT_GLOBAL_REQUIRED_CODE)

        with pytest.raises(CoreException) as caught:
            await for_each_tenant(ctx, [uuid4(), uuid4()], work, concurrency=2)

        assert caught.value.code == TENANT_GLOBAL_REQUIRED_CODE

    @pytest.mark.parametrize("concurrency", [1, 2])
    async def test_a_tenant_whose_work_is_cancelled_stops_the_pass(self, concurrency: int) -> None:
        ctx = _ctx()
        cancelled, other = uuid4(), uuid4()
        finished: list[UUID] = []

        async def work(tenant: TenantIdentity) -> None:
            if tenant.tenant_id == cancelled:
                future = asyncio.get_running_loop().create_future()
                future.cancel()
                await future

            await asyncio.sleep(0.05)
            finished.append(tenant.tenant_id)

        with pytest.raises(asyncio.CancelledError):
            await for_each_tenant(ctx, [cancelled, other], work, concurrency=concurrency)

        assert finished == []

    async def test_cancelling_a_concurrent_pass_cancels_its_tenants(self) -> None:
        ctx = _ctx()
        started = asyncio.Event()
        finished: list[UUID] = []

        async def work(tenant: TenantIdentity) -> None:
            started.set()
            await asyncio.sleep(10)
            finished.append(tenant.tenant_id)

        task = asyncio.create_task(
            for_each_tenant(ctx, [uuid4(), uuid4()], work, concurrency=2)
        )
        await started.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert finished == []

    async def test_concurrency_below_one_is_refused(self) -> None:
        async def work(tenant: TenantIdentity) -> None:
            return None

        with pytest.raises(CoreException, match="concurrency"):
            await for_each_tenant(_ctx(), [], work, concurrency=0)


class TestEachTenant:
    async def test_it_walks_every_tenant_once_in_id_order(self) -> None:
        port = MockTenantManagementPort(state=MockState(), route="tenancy")
        tenants = [await port.provision_tenant(tenant_key=f"t{i}") for i in range(5)]
        await port.deactivate_tenant(tenants[0].tenant_id)

        walked = [t.tenant_id async for t in each_tenant(port, page_size=2)]
        active = [t.tenant_id async for t in each_tenant(port, active_only=True, page_size=2)]

        assert walked == sorted(t.tenant_id for t in tenants)
        assert active == sorted(t.tenant_id for t in tenants[1:])

    async def test_a_page_size_below_one_is_refused(self) -> None:
        port = MockTenantManagementPort(state=MockState(), route="tenancy")

        with pytest.raises(CoreException, match="page_size"):
            [t async for t in each_tenant(port, page_size=0)]

    async def test_it_drives_for_each_tenant(self) -> None:
        port = MockTenantManagementPort(state=MockState(), route="tenancy")
        tenants = [await port.provision_tenant() for _ in range(3)]

        async def work(tenant: TenantIdentity) -> str:
            return tenant.tenant_key or ""

        fan = await for_each_tenant(_ctx(), each_tenant(port, page_size=2), work)

        assert set(fan.results) == {t.tenant_id for t in tenants}
