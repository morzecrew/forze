"""Wiring the directory store: refusals, tenant isolation, encryption, the startup step."""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

import pytest

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.storage import StorageSpec, UploadedObject
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import CryptoDepsModule, LifecyclePlan
from forze.base.exceptions import CoreException, ExceptionKind
from forze.testing import context_from_deps, context_from_modules
from forze_localfs import (
    LocalFsClient,
    LocalFsDepsModule,
    LocalFsStorageConfig,
    localfs_lifecycle_step,
)
from forze_mock import MockKeyManagement

from .conftest import ports

# ----------------------- #

_FIRST = UUID("11111111-1111-1111-1111-111111111111")
_SECOND = UUID("22222222-2222-2222-2222-222222222222")


@pytest.mark.parametrize("accessor", ["query", "command", "uploads"])
def test_a_direct_transfer_spec_is_refused(client: LocalFsClient, accessor: str) -> None:
    ctx = context_from_deps(
        LocalFsDepsModule(client=client, storages={"docs": LocalFsStorageConfig(bucket="docs")})()
    )

    with pytest.raises(CoreException) as refused:
        getattr(ctx.storage, accessor)(StorageSpec(name="docs", direct_transfer=True))

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "localfs_direct_transfer_unsupported"


# ....................... #


def test_a_dedicated_floor_is_refused(client: LocalFsClient) -> None:
    with pytest.raises(CoreException, match="localfs_storage_tenancy_validation_failed"):
        LocalFsDepsModule(
            client=client,
            required_tenant_isolation="dedicated",
            storages={"docs": LocalFsStorageConfig(bucket=lambda tenant: f"t-{tenant}")},
        )


def test_a_namespace_floor_needs_a_bucket_per_tenant(client: LocalFsClient) -> None:
    with pytest.raises(CoreException, match="localfs_storage_tenancy_validation_failed"):
        LocalFsDepsModule(
            client=client,
            required_tenant_isolation="namespace",
            storages={"docs": LocalFsStorageConfig(bucket="docs", tenant_aware=True)},
        )


async def test_a_bucket_per_tenant_keeps_each_tenant_in_its_own_directory(
    client: LocalFsClient, root: Path
) -> None:
    def per_tenant(tenant: UUID | None) -> str:
        return f"t-{tenant}"

    ctx = context_from_deps(
        LocalFsDepsModule(
            client=client,
            required_tenant_isolation="namespace",
            storages={"docs": LocalFsStorageConfig(bucket=per_tenant)},
        )()
    )
    spec = StorageSpec(name="docs")
    stored = {}

    for tenant in (_FIRST, _SECOND):
        await client.create_bucket(f"t-{tenant}")

        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
            stored[tenant] = await ctx.storage.command(spec).upload(
                UploadedObject(filename="a.txt", data=str(tenant).encode())
            )

    for tenant, other in ((_FIRST, _SECOND), (_SECOND, _FIRST)):
        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
            query = ctx.storage.query(spec)

            assert (await query.download(stored[tenant].key)).data == str(tenant).encode()

            with pytest.raises(CoreException) as missing:
                await query.download(stored[other].key)

            assert missing.value.kind is ExceptionKind.NOT_FOUND

    assert sorted(path.name for path in root.iterdir()) == [f"t-{_FIRST}", f"t-{_SECOND}"]


# ....................... #


async def test_encrypt_keeps_only_ciphertext_on_disk(client: LocalFsClient, root: Path) -> None:
    ctx = context_from_modules(
        CryptoDepsModule(kms=MockKeyManagement(), directory=StaticKeyDirectory(KeyRef(key_id="cmk"))),
        LocalFsDepsModule(
            client=client, storages={"docs": LocalFsStorageConfig(bucket="docs", encrypt=True)}
        ),
    )
    await client.create_bucket("docs")
    spec = StorageSpec(name="docs")
    secret = b"the plaintext nobody may read off the disk"

    stored = await ctx.storage.command(spec).upload(UploadedObject(filename="s.txt", data=secret))

    assert (await ctx.storage.query(spec).download(stored.key)).data == secret
    assert all(secret not in path.read_bytes() for path in root.rglob("*") if path.is_file())

    with pytest.raises(CoreException) as refused:
        ctx.storage.query(StorageSpec(name="docs", direct_transfer=True))

    assert refused.value.kind is ExceptionKind.CONFIGURATION


# ....................... #


async def test_the_startup_step_checks_the_root_and_sweeps(client: LocalFsClient, root: Path) -> None:
    await client.create_bucket("docs")
    query, command = ports(client, "docs")
    stored = await command.upload(UploadedObject(filename="a.txt", data=b"kept"))
    blob = next(path for path in root.rglob("*") if path.is_file() and path.suffix not in (".json", ".lock"))
    orphan = blob.with_name(f"{blob.name.split('.')[0]}.{'0' * 32}")
    orphan.write_bytes(b"orphan")

    ctx = context_from_deps(LocalFsDepsModule(client=client)())
    plan = LifecyclePlan.from_steps(localfs_lifecycle_step()).freeze()
    await plan.startup(ctx)
    await plan.shutdown(ctx)

    assert not orphan.exists()
    assert (await query.download(stored.key)).data == b"kept"

    missing = context_from_deps(LocalFsDepsModule(client=LocalFsClient(root=root / "absent"))())

    with pytest.raises(CoreException) as refused:
        await plan.startup(missing)

    assert refused.value.code == "localfs_root_invalid"
