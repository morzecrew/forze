"""Reproduce the row-8 measurements behind envelope v2's bounds.

Run from the repository root with the project virtualenv::

    PYTHONPATH=$PWD/src:$PWD/tests .venv/bin/python -m tests.support.envelope_v2.measure_bounds

``--containers`` also starts the AWS (floci), Vault and GCP KMS emulators Docker images to
measure their wrapped-key sizes. Yandex Cloud has no emulator and no credentials here, so its
wrapped blob is recorded as unmeasured; the adapter passes the provider's ciphertext through.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from typing import Final
from uuid import UUID

KEY_ID_TENANT: Final = UUID("00000000-0000-0000-0000-000000000001")
"""Fixed tenant id, so key-id template lengths reproduce byte for byte."""


def _out(text: str) -> None:
    sys.stdout.write(text + "\n")


def _measure_adapters() -> None:
    from forze.application.contracts.crypto import KeyRef
    from forze_kms.local import LocalKeyManagement
    from forze_mock.adapters.crypto import MockKeyManagement

    local = LocalKeyManagement({"k1": b"\x01" * 32})
    local_key = local.generate_data_key_sync(KeyRef(key_id="k1", version="v1"))
    mock = MockKeyManagement()
    mock_key = asyncio.run(mock.generate_data_key(KeyRef(key_id="k1", version="v1")))

    _out(f"local wrapped_dek={len(local_key.wrapped)} key_id={len(local_key.key_id)}")
    _out(f"mock wrapped_dek={len(mock_key.wrapped)} key_id={len(mock_key.key_id)}")


def _measure_key_ids() -> None:
    from forze.application.contracts.crypto import TenantTemplateKeyDirectory
    from forze.application.contracts.tenancy import TenantIdentity

    tenant = TenantIdentity(tenant_id=KEY_ID_TENANT)
    templates = (
        ("aws-alias", "alias/tenant-{tenant_id}"),
        ("aws-arn", "arn:aws:kms:us-east-1:123456789012:key/{tenant_id}"),
        (
            "gcp",
            "projects/forze-test/locations/global/keyRings/ring-measure01/cryptoKeys/tenant-{tenant_id}",
        ),
        ("vault", "tenant-{tenant_id}"),
        ("local", "local:{tenant_id}"),
    )

    for name, template in templates:
        directory = TenantTemplateKeyDirectory(template=template, default_key_id="x")
        key_id = directory.resolve_sync(tenant).key_id
        _out(f"key_id {name} len={len(key_id)}")

    _out(f"key_ns aws len={len('aws-kms:eu-central-1')}")
    _out(f"key_ns vault len={len('vault:transit')}")
    _out(f"key_ns local len={len('local:' + '0' * 64)}")
    _out(f"key_version vault-v11 len={len('v11')} yc-uuid len={len(str(KEY_ID_TENANT))}")


def _measure_limits() -> None:
    import botocore.session

    from forze.application.integrations.storage import adapter as storage_adapter
    from forze.base.crypto import DEFAULT_CHUNK_SIZE, DEFAULT_MAX_CHUNK_SIZE
    from forze_localfs.kernel import disk

    shape = (
        botocore.session.get_session()
        .get_service_model("kms")
        .operation_model("GenerateDataKey")
        .output_shape.members["CiphertextBlob"]
    )

    _out(f"aws CiphertextBlob parser-bound max={shape.metadata['max']}")
    _out(f"DEFAULT_CHUNK_SIZE={DEFAULT_CHUNK_SIZE} DEFAULT_MAX_CHUNK_SIZE={DEFAULT_MAX_CHUNK_SIZE}")
    _out(f"storage stream_part_size={storage_adapter._DEFAULT_STREAM_PART_SIZE}")  # pyright: ignore[reportPrivateUsage]
    _out(f"storage header_probe={storage_adapter._HEADER_PROBE_SIZE}")  # pyright: ignore[reportPrivateUsage]
    _out(f"localfs disk chunk={disk._CHUNK}")  # pyright: ignore[reportPrivateUsage]
    _out(f"max_frames={5 * (1 << 40) // DEFAULT_MAX_CHUNK_SIZE}")


async def _measure_containers() -> None:
    import hvac
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs
    from testcontainers.vault import VaultContainer

    from forze.application.contracts.crypto import KeyRef
    from forze_kms.aws import AwsKmsClient, AwsKmsKeyManagement
    from forze_kms.gcp import GcpKmsClient, GcpKmsKeyManagement
    from forze_vault import VaultConfig, VaultTransitKeyManagement
    from forze_vault.kernel.client import VaultClient
    from tests.support.floci import FlociContainer

    with FlociContainer() as floci:
        client = AwsKmsClient()
        await client.initialize(
            endpoint=floci.get_url(),
            region_name="us-east-1",
            access_key_id="test",
            secret_access_key="test",
        )
        try:
            async with client.client() as c:
                cmk = (await c.create_key(Description="forze-measure"))["KeyMetadata"]["KeyId"]
                alias = f"alias/tenant-{KEY_ID_TENANT}"
                await c.create_alias(AliasName=alias, TargetKeyId=cmk)
            key = await AwsKmsKeyManagement(client=client).generate_data_key(KeyRef(key_id=cmk))
            _out(f"aws-floci wrapped_dek={len(key.wrapped)} cmk_id={len(cmk)} alias={len(alias)}")
        finally:
            await client.close()

    prepared = VaultContainer("hashicorp/vault:1.16.1")
    with prepared as container:
        http = hvac.Client(url=container.get_connection_url(), token=container.root_token)
        http.sys.enable_secrets_engine(backend_type="transit", path="transit")
        http.secrets.transit.create_key(name="app-cmk", mount_point="transit")
        config = VaultConfig(
            url=container.get_connection_url(),
            token=container.root_token,
            transit_mount="transit",
            verify=False,
        )
        vault = VaultClient(config=config)
        await vault.initialize()
        try:
            kms = VaultTransitKeyManagement(client=vault)
            for _ in range(10):
                http.secrets.transit.rotate_key(name="app-cmk", mount_point="transit")
            key = await kms.generate_data_key(KeyRef(key_id="app-cmk"))
            _out(f"vault-transit wrapped_dek={len(key.wrapped)} version={key.key_version}")
        finally:
            await vault.close()

    image = (
        "winor30/fake-cloud-kms@sha256:"
        "593b9e805af5fb8c8e302b3eded004aa84ffb2c1b24cc5888fb89dc45b1b5908"
    )
    container = DockerContainer(image).with_exposed_ports(9010)
    container.start()
    try:
        wait_for_logs(container, "Cloud KMS emulator listening", timeout=60)
        host = container.get_container_host_ip()
        port = container.get_exposed_port(9010)
        gcp = GcpKmsClient(allow_insecure_emulator=host not in {"localhost", "127.0.0.1", "::1"})
        await gcp.initialize(endpoint=f"{host}:{port}")
        try:
            from google.cloud.kms_v1.types import CryptoKey

            location = "projects/forze-test/locations/global"
            ring = f"{location}/keyRings/ring-measure01"
            async with gcp.client() as c:
                await c.create_key_ring(parent=location, key_ring_id="ring-measure01", key_ring={})
                await c.create_crypto_key(
                    parent=ring,
                    crypto_key_id="cmk-measure01",
                    crypto_key=CryptoKey(purpose=CryptoKey.CryptoKeyPurpose.ENCRYPT_DECRYPT),
                )
            name = f"{ring}/cryptoKeys/cmk-measure01"
            key = await GcpKmsKeyManagement(client=gcp).generate_data_key(KeyRef(key_id=name))
            _out(f"gcp-emulator wrapped_dek={len(key.wrapped)} key_id={len(name)}")
        finally:
            await gcp.close()
    finally:
        container.stop()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--containers", action="store_true")
    args = parser.parse_args()

    _measure_adapters()
    _measure_key_ids()
    _measure_limits()

    if args.containers:
        asyncio.run(_measure_containers())
    else:
        _out("yc wrapped_dek unmeasured (no emulator); see the p2 measurement note")


if __name__ == "__main__":
    main()
