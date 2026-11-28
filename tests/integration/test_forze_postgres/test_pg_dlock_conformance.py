"""Postgres distributed lock against the shared conformance battery.

The leg where the counter is a ``bigint`` column: exactness to the ceiling and the
never-lower advance are properties of the statements here, not of a Python dict.
"""

from __future__ import annotations

from datetime import timedelta
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

pytest.importorskip("psycopg")

from forze.application.contracts.dlock import DistributedLockSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze_postgres.adapters.dlock import PostgresDistributedLockAdapter
from forze_postgres.adapters.store_schema import dlock_shape
from forze_postgres.execution.deps.configs import PostgresDistributedLockConfig
from tests.support.dlock_conformance import DLOCK_BATTERY, Check, DlockHarness
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

_SPEC = DistributedLockSpec(name="conformance", ttl=timedelta(seconds=60))


@pytest_asyncio.fixture
async def harness(pg_client) -> DlockHarness:
    table = f"dlock_conf_{uuid4().hex[:8]}"
    shape = dlock_shape(PostgresDistributedLockConfig(relation=UNUSED_RELATION))
    await create_owned_table(pg_client, shape, "public", table)
    plain = PostgresDistributedLockConfig(relation=("public", table))
    aware = PostgresDistributedLockConfig(relation=("public", table), tenant_aware=True)

    def _for_tenant(tenant: UUID) -> PostgresDistributedLockAdapter:
        # One table, two tenants: isolation is the tenant_id column of the key.
        return PostgresDistributedLockAdapter(
            client=pg_client,
            config=aware,
            spec=_SPEC,
            tenant_aware=True,
            tenant_provider=lambda: TenantIdentity(tenant_id=tenant),
        )

    return DlockHarness(
        lock=PostgresDistributedLockAdapter(client=pg_client, config=plain, spec=_SPEC),
        for_tenant=_for_tenant,
    )


@pytest.mark.conformance(plane="dlock", engine="postgres")
@pytest.mark.parametrize("check", DLOCK_BATTERY, ids=lambda check: check.__name__)
async def test_dlock_battery(check: Check, harness: DlockHarness) -> None:
    await check(harness)
