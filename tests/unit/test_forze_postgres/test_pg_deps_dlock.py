"""Postgres lock routes: both ports from one config, and a tenant-global lock outside the floor.

# covers: PostgresDepsModule.__attrs_post_init__
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from forze.application.contracts.dlock import DistributedLockSpec
from forze.application.contracts.secrets import SecretRef
from forze.base.exceptions import CoreException
from forze.testing import context_from_deps, unguarded
from forze_postgres import PostgresDepsModule, PostgresDistributedLockConfig
from forze_postgres.adapters.dlock import PostgresDistributedLockAdapter
from forze_postgres.execution.deps import PostgresDocumentConfig
from forze_postgres.kernel.client import PostgresClient, RoutedPostgresClient

# ----------------------- #

LEADER = PostgresDistributedLockConfig(relation=("app", "dlocks"), tenant_global=True)


def _floored(**routes: Any) -> PostgresDepsModule:
    return PostgresDepsModule(
        client=PostgresClient(), required_tenant_isolation="tagged", **routes
    )


# ....................... #


def test_both_lock_ports_resolve_to_the_adapter_of_the_route() -> None:
    config = PostgresDistributedLockConfig(relation=("app", "dlocks"))
    ctx = context_from_deps(PostgresDepsModule(client=PostgresClient(), dlocks={"jobs": config})())
    # Fail-closed gates pass: the adapter reports fencing tokens and fence advance.
    spec = DistributedLockSpec(
        name="jobs", ttl=timedelta(seconds=5), requires_fence_advance=True
    )

    query = ctx.dlock.query(spec)
    command = unguarded(ctx.dlock.command(spec))

    assert isinstance(query, PostgresDistributedLockAdapter)
    assert isinstance(command, PostgresDistributedLockAdapter)
    assert command.config is config and command.spec is spec


def test_a_floored_module_with_only_a_tenant_global_lock_is_accepted() -> None:
    _floored(dlocks={"leader": LEADER})


def test_a_tenant_aware_lock_meets_the_floor_beside_a_tenant_global_one() -> None:
    _floored(
        dlocks={
            "leader": LEADER,
            "invoices": PostgresDistributedLockConfig(
                relation=("app", "dlocks"), tenant_aware=True
            ),
        },
        rw_documents={
            "orders": PostgresDocumentConfig(
                read=("app", "orders"),
                write=("app", "orders"),
                bookkeeping_strategy="application",
                tenant_aware=True,
            ),
        },
    )


def test_an_unmarked_plain_lock_is_held_to_the_floor() -> None:
    with pytest.raises(CoreException) as caught:
        _floored(dlocks={"jobs": PostgresDistributedLockConfig(relation=("app", "dlocks"))})

    assert caught.value.code == "postgres_tenancy_validation_failed"


@pytest.mark.parametrize(
    "config",
    [
        pytest.param(
            PostgresDistributedLockConfig(
                relation=("app", "dlocks"), tenant_global=True, tenant_aware=True
            ),
            id="tenant-aware",
        ),
        pytest.param(
            PostgresDistributedLockConfig(
                relation=lambda tenant_id: (f"t_{tenant_id}", "dlocks"), tenant_global=True
            ),
            id="per-tenant-relation",
        ),
    ],
)
def test_a_tenant_scoped_lock_cannot_be_tenant_global(
    config: PostgresDistributedLockConfig,
) -> None:
    with pytest.raises(CoreException) as caught:
        PostgresDepsModule(client=PostgresClient(), dlocks={"leader": config})

    assert "is tenant-global" in caught.value.summary


def test_a_tenant_global_lock_on_a_routed_client_is_refused() -> None:
    tenant = UUID("11111111-1111-1111-1111-111111111111")
    routed = RoutedPostgresClient(
        secrets=MagicMock(),
        secret_ref_for_tenant=lambda t: SecretRef(path=f"tenants/{t}/dsn"),
        tenant_provider=lambda: tenant,
    )

    with pytest.raises(CoreException) as caught:
        PostgresDepsModule(
            client=routed,
            introspector_cache_partition_key=lambda: str(tenant),
            dlocks={"leader": LEADER},
        )

    assert "is tenant-global" in caught.value.summary
