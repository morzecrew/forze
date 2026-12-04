"""A tenant-aware model route refuses an unbound caller in the mock, as the HTTP adapters do.

The HTTP inference, embeddings and rerank adapters resolve their model per tenant and fail
closed when a tenant-aware route has no tenant bound. A mock that served the call anyway
would pass every simulation of that mistake.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import uuid4

import pytest
from pydantic import BaseModel

from forze.application.contracts.embeddings import EmbeddingsProviderDepKey, EmbeddingsSpec
from forze.application.contracts.inference import InferenceDepKey, InferenceSpec
from forze.application.contracts.rerank import RerankDepKey, RerankSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze.testing import context_from_modules
from forze_mock import MockDepsModule, MockRouteConfig

pytestmark = pytest.mark.unit

# ----------------------- #


class _In(BaseModel):
    x: float


class _Out(BaseModel):
    y: float


_ROUTE = "model"

_RESOLVE: dict[str, Callable[[ExecutionContext], Any]] = {
    "inference": lambda ctx: ctx.deps.provide(InferenceDepKey)(
        ctx, InferenceSpec(name=_ROUTE, input=_In, output=_Out)
    ),
    "embeddings": lambda ctx: ctx.deps.provide(EmbeddingsProviderDepKey)(
        ctx, EmbeddingsSpec(name=_ROUTE, dimensions=4)
    ),
    "rerank": lambda ctx: ctx.deps.provide(RerankDepKey)(ctx, RerankSpec(name=_ROUTE)),
}


@pytest.mark.parametrize("port", sorted(_RESOLVE))
def test_a_tenant_aware_route_refuses_a_caller_with_no_tenant(port: str) -> None:
    ctx = context_from_modules(
        MockDepsModule(routes={_ROUTE: MockRouteConfig(tenant_aware=True)})
    )

    with pytest.raises(CoreException) as caught:
        _RESOLVE[port](ctx)

    assert caught.value.code == "tenant_required"


@pytest.mark.parametrize("port", sorted(_RESOLVE))
def test_a_tenant_aware_route_serves_a_bound_tenant(port: str) -> None:
    ctx = context_from_modules(
        MockDepsModule(routes={_ROUTE: MockRouteConfig(tenant_aware=True)})
    )

    with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=uuid4())):
        assert _RESOLVE[port](ctx) is not None


@pytest.mark.parametrize("port", sorted(_RESOLVE))
def test_a_route_that_is_not_tenant_aware_needs_no_tenant(port: str) -> None:
    for module in (MockDepsModule(), MockDepsModule(routes={_ROUTE: MockRouteConfig()})):
        assert _RESOLVE[port](context_from_modules(module)) is not None
