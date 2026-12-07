"""The mock document leg and the directory-storage object leg of the migration battery."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from forze.application.contracts.storage import StorageSpec
from forze.testing import context_from_deps
from forze_localfs import LocalFsClient, LocalFsDepsModule, LocalFsStorageConfig
from forze_mock.adapters import MockState
from tests.support.crypto_migration_conformance import (
    DOCUMENT_MIGRATION_BATTERY,
    OBJECT_MIGRATION_BATTERY,
    DocumentCheck,
    DocumentMigrationHarness,
    ObjectCheck,
    ObjectMigrationHarness,
    crypto_deps,
    mock_documents,
)

# ----------------------- #


@pytest.fixture
def documents() -> DocumentMigrationHarness:
    state = MockState()
    sealed = mock_documents(state)
    plain = mock_documents(state, encrypted=False)

    return DocumentMigrationHarness(
        query=sealed, command=sealed, plain_query=plain, plain_command=plain, backend="mock"
    )


@pytest.mark.parametrize("check", DOCUMENT_MIGRATION_BATTERY, ids=lambda check: check.__name__)
async def test_document_migration_battery(
    check: DocumentCheck, documents: DocumentMigrationHarness
) -> None:
    await check(documents)


# ....................... #


@pytest.fixture
async def objects(tmp_path: Path) -> ObjectMigrationHarness:
    root = tmp_path / "store"
    root.mkdir()
    client = LocalFsClient(root=root)
    await client.create_bucket("files")

    def ports(encrypt: bool) -> tuple[Any, Any]:
        ctx = context_from_deps(
            crypto_deps(),
            LocalFsDepsModule(
                client=client,
                storages={"files": LocalFsStorageConfig(bucket="files", encrypt=encrypt)},
            )(),
        )
        storage = StorageSpec(name="files")

        return ctx.storage.query(storage), ctx.storage.command(storage)

    query, command = ports(True)
    plain_query, plain_command = ports(False)

    return ObjectMigrationHarness(
        query=query,
        command=command,
        plain_query=plain_query,
        plain_command=plain_command,
        backend="localfs",
    )


@pytest.mark.parametrize("check", OBJECT_MIGRATION_BATTERY, ids=lambda check: check.__name__)
async def test_object_migration_battery(
    check: ObjectCheck, objects: ObjectMigrationHarness
) -> None:
    await check(objects)
