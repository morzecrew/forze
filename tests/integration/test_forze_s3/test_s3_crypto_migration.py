"""The S3 leg of the migration battery: object sweep accounting and verify over a real bucket."""

from __future__ import annotations

from typing import Any

import pytest

from forze.application.contracts.storage import StorageSpec
from forze_s3.execution.deps import S3DepsModule
from forze_s3.execution.deps.configs import S3StorageConfig
from tests.support.crypto_migration_conformance import (
    OBJECT_MIGRATION_BATTERY,
    ObjectCheck,
    ObjectMigrationHarness,
    crypto_deps,
)
from tests.support.execution_context import context_from_deps

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.fixture
def harness(s3_client: Any, s3_bucket: str) -> ObjectMigrationHarness:
    def ports(encrypt: bool) -> tuple[Any, Any]:
        ctx = context_from_deps(
            crypto_deps(),
            S3DepsModule(
                client=s3_client,
                storages={s3_bucket: S3StorageConfig(bucket=s3_bucket, encrypt=encrypt)},
            )(),
        )
        storage = StorageSpec(name=s3_bucket)

        return ctx.storage.query(storage), ctx.storage.command(storage)

    query, command = ports(True)
    plain_query, plain_command = ports(False)

    return ObjectMigrationHarness(
        query=query,
        command=command,
        plain_query=plain_query,
        plain_command=plain_command,
        backend="s3",
    )


@pytest.mark.parametrize("check", OBJECT_MIGRATION_BATTERY, ids=lambda check: check.__name__)
async def test_object_migration_battery(
    check: ObjectCheck, harness: ObjectMigrationHarness
) -> None:
    await check(harness)
