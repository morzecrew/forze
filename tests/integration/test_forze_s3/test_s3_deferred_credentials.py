"""Two storages at two endpoints, with credentials that arrive and rotate at runtime.

Two RustFS servers stand in for a bucket and its mirror at another provider. Each storage
names a :class:`DeferredS3Client` whose provider hands out temporary credentials from the
server's STS ``AssumeRole``, so every resolution is a new key pair and RustFS checks it.
"""

import shutil
import time
import urllib.error
import urllib.request
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from typing import Any
from uuid import uuid4

import aioboto3
import pytest
import pytest_asyncio

from forze.application.contracts.storage import StorageSpec, UploadedObject
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze.testing import context_from_deps
from forze_s3 import (
    DeferredS3Client,
    S3Client,
    S3ClientCredentials,
    S3Config,
    S3DepsModule,
    S3StorageConfig,
)
from tests.support.rustfs import RustfsContainer

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

_ROOT = ("minioadmin", "minioadmin")
_CONFIG = S3Config(s3={"addressing_style": "path"}, region_name="us-east-1")


def _endpoint(container: RustfsContainer) -> str:
    endpoint = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(9000)}"
    deadline = time.monotonic() + 60

    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"{endpoint}/minio/health/live", timeout=2) as resp:
                if resp.status == 200:
                    return endpoint
        except (urllib.error.URLError, TimeoutError, OSError):
            time.sleep(0.5)

    raise RuntimeError(f"RustFS did not become healthy: {endpoint}")


@pytest.fixture(scope="module")
def endpoints() -> Iterator[tuple[str, str]]:
    if shutil.which("docker") is None:
        pytest.skip("Docker is required for S3 integration tests")

    with RustfsContainer() as primary, RustfsContainer() as mirror:
        yield _endpoint(primary), _endpoint(mirror)


class _StsProvider:
    """Temporary credentials from the endpoint's STS; the first *bad* answers are unknown keys."""

    def __init__(self, endpoint: str, *, bad: int = 0) -> None:
        self.endpoint = endpoint
        self.bad = bad
        self.calls = 0
        self.issued: list[str] = []

    async def __call__(self, ctx: ExecutionContext) -> S3ClientCredentials:
        self.calls += 1

        if self.bad:
            self.bad -= 1
            return S3ClientCredentials(access_key_id="AKIA-UNKNOWN", secret_access_key="nope")

        async with aioboto3.Session().client(
            "sts",
            endpoint_url=self.endpoint,
            aws_access_key_id=_ROOT[0],
            aws_secret_access_key=_ROOT[1],
            region_name="us-east-1",
        ) as sts:
            issued = (
                await sts.assume_role(
                    RoleArn="arn:aws:iam::000000000000:role/forze-test",
                    RoleSessionName="forze-test",
                    DurationSeconds=900,
                )
            )["Credentials"]

        self.issued.append(issued["AccessKeyId"])

        return S3ClientCredentials(
            access_key_id=issued["AccessKeyId"],
            secret_access_key=issued["SecretAccessKey"],
            session_token=issued["SessionToken"],
            expires_at=issued["Expiration"],
        )


async def _root_keys(endpoint: str, bucket: str) -> list[str]:
    client = S3Client()
    await client.initialize(endpoint, *_ROOT, config=_CONFIG)

    try:
        async with client.client():
            if not await client.bucket_exists(bucket):
                return []

            items, _ = await client.list_objects(bucket)

    finally:
        await client.close()

    return [item.key for item in items]


@pytest_asyncio.fixture
async def wiring(endpoints: tuple[str, str]) -> AsyncIterator[dict[str, Any]]:
    run = uuid4().hex[:10]
    primary_provider = _StsProvider(endpoints[0])
    mirror_provider = _StsProvider(endpoints[1], bad=1)
    primary = DeferredS3Client(endpoint=endpoints[0], credentials=primary_provider, config=_CONFIG)
    mirror = DeferredS3Client(endpoint=endpoints[1], credentials=mirror_provider, config=_CONFIG)
    ctx = context_from_deps(
        S3DepsModule(
            storages={
                "snapshots": S3StorageConfig(bucket=f"snap-{run}", client=primary),
                "mirror": S3StorageConfig(bucket=f"mirror-{run}", client=mirror),
            },
        )()
    )

    await primary.startup()
    await mirror.startup()

    yield {
        "ctx": ctx,
        "run": run,
        "endpoints": endpoints,
        "primary": (primary, primary_provider),
        "mirror": (mirror, mirror_provider),
    }

    await primary.close()
    await mirror.close()


# ....................... #


async def test_two_endpoints_with_runtime_credentials_rotate_independently(
    wiring: dict[str, Any],
) -> None:
    ctx: ExecutionContext = wiring["ctx"]
    primary, primary_provider = wiring["primary"]
    _, mirror_provider = wiring["mirror"]
    snapshots = ctx.storage.command(StorageSpec(name="snapshots"))
    mirror_cmd = ctx.storage.command(StorageSpec(name="mirror"))
    mirror_query = ctx.storage.query(StorageSpec(name="mirror"))

    # Startup touched nothing.
    assert primary_provider.calls == mirror_provider.calls == 0
    assert await primary.health() == ("deferred", True)

    first = await snapshots.upload(UploadedObject(filename="one.bin", data=b"one"))

    # The mirror's first set is an unknown key: the store rejects it, the call fails and is
    # not retried, and the next call resolves a working set. An upload starts with a HEAD of
    # the bucket, whose refusal carries no error code, only the status.
    with pytest.raises(CoreException):
        await mirror_cmd.upload(UploadedObject(filename="one.bin", data=b"one"))

    assert mirror_provider.calls == 1
    copy = await mirror_cmd.upload(UploadedObject(filename="one.bin", data=b"one"))
    assert mirror_provider.calls == 2
    assert (await mirror_query.list(10, 0)).total == 1

    # Rotate the primary at runtime: a new temporary key pair, and the store accepts it.
    primary.invalidate()
    second = await snapshots.upload(UploadedObject(filename="two.bin", data=b"two"))

    assert primary_provider.calls == 2
    assert len(set(primary_provider.issued)) == 2
    assert mirror_provider.calls == 2  # the mirror kept its set

    snap_bucket = f"snap-{wiring['run']}"
    mirror_bucket = f"mirror-{wiring['run']}"
    primary_endpoint, mirror_endpoint = wiring["endpoints"]

    assert sorted(await _root_keys(primary_endpoint, snap_bucket)) == sorted(
        [first.key, second.key]
    )
    assert await _root_keys(mirror_endpoint, mirror_bucket) == [copy.key]
    assert await _root_keys(mirror_endpoint, snap_bucket) == []
    assert await _root_keys(primary_endpoint, mirror_bucket) == []

    downloaded = await ctx.storage.query(StorageSpec(name="snapshots")).download(second.key)
    assert downloaded.data == b"two"
    assert (await primary.health())[1] is True


async def test_a_probe_the_store_rejects_lets_the_next_call_resolve(
    wiring: dict[str, Any],
) -> None:
    ctx: ExecutionContext = wiring["ctx"]
    mirror, mirror_provider = wiring["mirror"]

    # Presigning signs locally, so the unknown first set goes live without meeting the store,
    # as a set revoked after its last call would sit there with no traffic.
    await mirror.bound(ctx).presign_download_url(
        f"mirror-{wiring['run']}", "k", expires_in=timedelta(minutes=1)
    )
    assert mirror_provider.calls == 1

    assert await mirror.health() == ("deferred", True)
    assert mirror_provider.calls == 1

    mirror_cmd = ctx.storage.command(StorageSpec(name="mirror"))
    await mirror_cmd.upload(UploadedObject(filename="one.bin", data=b"one"))

    assert mirror_provider.calls == 2
    assert await mirror.health() == ("ok", True)
