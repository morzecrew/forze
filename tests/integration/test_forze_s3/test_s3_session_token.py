"""Temporary credentials (key pair plus session token) from an STS ``AssumeRole`` endpoint.

Both servers in the matrix issue credentials through ``AssumeRole``. Only RustFS checks the
token on S3 calls; floci accepts any token, so the leg proving the token is required runs on
RustFS alone.
"""

from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import aioboto3
import pytest
import pytest_asyncio

from forze.base.exceptions import CoreException
from forze_s3.kernel.client import S3Client, S3Config

# ----------------------- #

_CONFIG = S3Config(s3={"addressing_style": "path"}, region_name="us-east-1")


async def _assume_role(backend: Any) -> dict[str, str]:
    async with aioboto3.Session().client(
        "sts",
        endpoint_url=backend.endpoint,
        aws_access_key_id=backend.access_key,
        aws_secret_access_key=backend.secret_key,
        region_name="us-east-1",
    ) as sts:
        response = await sts.assume_role(
            RoleArn="arn:aws:iam::000000000000:role/forze-test",
            RoleSessionName="forze-test",
            DurationSeconds=900,
        )

    return response["Credentials"]


@pytest_asyncio.fixture
async def temporary_credentials(s3_backend: Any) -> dict[str, str]:
    return await _assume_role(s3_backend)


@pytest_asyncio.fixture
async def token_client(
    s3_backend: Any, temporary_credentials: dict[str, str]
) -> AsyncIterator[S3Client]:
    client = S3Client()
    await client.initialize(
        s3_backend.endpoint,
        temporary_credentials["AccessKeyId"],
        temporary_credentials["SecretAccessKey"],
        config=_CONFIG,
        session_token=temporary_credentials["SessionToken"],
    )

    yield client

    await client.close()


# ....................... #


@pytest.mark.asyncio
async def test_temporary_credentials_upload_download_and_list(token_client: S3Client) -> None:
    bucket = f"forze-sts-{uuid4().hex[:12]}"

    async with token_client.client():
        await token_client.create_bucket(bucket)
        await token_client.upload_bytes(bucket=bucket, key="a/one.txt", data=b"one")

        assert (await token_client.download_bytes(bucket, "a/one.txt")).data == b"one"

        items, total = await token_client.list_objects(bucket=bucket, prefix="a/")

    assert total == 1
    assert items[0].key == "a/one.txt"


@pytest.mark.asyncio
async def test_the_pair_without_its_token_is_refused(
    s3_backend: Any, temporary_credentials: dict[str, str]
) -> None:
    if s3_backend.name != "rustfs":
        pytest.skip("floci accepts S3 calls with any session token, or none")

    client = S3Client()
    await client.initialize(
        s3_backend.endpoint,
        temporary_credentials["AccessKeyId"],
        temporary_credentials["SecretAccessKey"],
        config=S3Config(
            s3={"addressing_style": "path"},
            region_name="us-east-1",
            retries={"max_attempts": 1},
        ),
    )

    try:
        async with client.client():
            with pytest.raises(CoreException):
                await client.list_objects(bucket=f"forze-sts-{uuid4().hex[:12]}")
    finally:
        await client.close()
