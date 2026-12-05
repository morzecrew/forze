"""Directory storage — the shared conformance battery, against real files under a temp root."""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze_localfs import LocalFsClient
from tests.support.storage_conformance import STORAGE_BATTERY, Check, StorageHarness

from .conftest import ports

# ----------------------- #


@pytest.fixture
async def harness(client: LocalFsClient) -> StorageHarness:
    await client.create_bucket("files")
    query, command = ports(client, "files")
    run = uuid4().hex[:8]

    return StorageHarness(
        cmd=command,
        query=query,
        key=lambda name: f"{name}-{run}",
        for_bucket=lambda bucket: ports(client, bucket),
    )


@pytest.mark.conformance(plane="storage", engine="localfs")
@pytest.mark.parametrize("check", STORAGE_BATTERY, ids=lambda check: check.__name__)
async def test_storage_battery(check: Check, harness: StorageHarness) -> None:
    await check(harness)
