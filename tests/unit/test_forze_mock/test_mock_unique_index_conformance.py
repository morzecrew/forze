"""The in-memory document store against the unique ``required_indexes`` battery."""

from __future__ import annotations

import pytest

from forze_mock import MockDepsModule
from forze_mock.execution.configs import MockRouteConfig
from tests.support.execution_context import context_from_modules
from tests.support.unique_index_conformance import (
    UNIQUE_INDEX_SPEC,
    assert_unique_indexes,
    assert_unique_per_tenant,
)

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.conformance(plane="unique_indexes", engine="mock")
async def test_unique_index_battery() -> None:
    ctx = context_from_modules(MockDepsModule())

    await assert_unique_indexes(
        ctx.doc.command(UNIQUE_INDEX_SPEC), ctx.doc.query(UNIQUE_INDEX_SPEC), update_matching=True
    )


async def test_a_unique_index_holds_per_tenant() -> None:
    routes = {str(UNIQUE_INDEX_SPEC.name): MockRouteConfig(tenant_aware=True)}

    await assert_unique_per_tenant(context_from_modules(MockDepsModule(routes=routes)))
