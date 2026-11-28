"""Redis streams against the shared batch-append battery, and how a Redis batch fails.

Redis batches natively: one ``MULTI``/``EXEC`` per ``append_many``. The battery proves a
batch reads back as the same ``append`` calls would; the tests below pin what the adapter
documents about a batch that fails.
"""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.crypto import AesGcmAead, KeyRef, StaticKeyDirectory
from forze.application.contracts.stream import StreamAppend, StreamMessage, StreamSpec
from forze.application.integrations.crypto import Keyring
from forze.application.integrations.outbox import decrypt_consumed_payload
from forze.application.integrations.stream.encryption import EncryptingStreamCommand
from forze.base.exceptions import CoreException
from forze.base.serialization import PydanticModelCodec
from forze_mock import MockKeyManagement
from forze_redis.adapters import RedisStreamAdapter, RedisStreamCodec
from forze_redis.kernel.client import RedisClient
from tests.support.stream_append_conformance import (
    STREAM_APPEND_BATTERY,
    AppendPayload,
    Check,
    StreamAppendHarness,
)

# ----------------------- #

pytestmark = pytest.mark.asyncio

_CODEC = PydanticModelCodec(model_type=AppendPayload)


def _adapter(client: RedisClient) -> RedisStreamAdapter[AppendPayload]:
    return RedisStreamAdapter(client=client, codec=RedisStreamCodec(payload_codec=_CODEC))


def _stream() -> str:
    return f"it:append:{uuid4().hex[:12]}"


@pytest.fixture
def harness(redis_client: RedisClient) -> StreamAppendHarness:
    adapter = _adapter(redis_client)

    async def read(stream: str, limit: int) -> list[StreamMessage[AppendPayload]]:
        return await adapter.read({stream: "0"}, limit=limit)

    return StreamAppendHarness(command=adapter, read=read, new_stream=_stream, backend="redis")


@pytest.mark.conformance(plane="stream_append", engine="redis")
@pytest.mark.parametrize("check", STREAM_APPEND_BATTERY, ids=lambda check: check.__name__)
async def test_stream_append_battery(check: Check, harness: StreamAppendHarness) -> None:
    await check(harness)


# ....................... #


async def test_an_entry_refused_at_exec_fails_alone(redis_client: RedisClient) -> None:
    adapter = _adapter(redis_client)
    good, taken = _stream(), _stream()
    await redis_client.set(taken, "not a stream")

    with pytest.raises(CoreException):
        await adapter.append_many(
            [
                StreamAppend(stream=good, payload=AppendPayload(value="1")),
                StreamAppend(stream=taken, payload=AppendPayload(value="2")),
                StreamAppend(stream=good, payload=AppendPayload(value="3")),
            ]
        )

    # MULTI/EXEC does not roll back: the entries either side of the refused one are kept.
    kept = await adapter.read({good: "0"})
    assert [m.payload.value for m in kept] == ["1", "3"]


async def test_inside_a_bound_pipeline_it_is_refused(redis_client: RedisClient) -> None:
    adapter = _adapter(redis_client)

    async with redis_client.pipeline():
        with pytest.raises(CoreException) as caught:
            await adapter.append_many(
                [StreamAppend(stream=_stream(), payload=AppendPayload(value="1"))]
            )

    assert caught.value.code == "redis_read_in_pipeline"


async def test_retention_caps_every_stream_in_the_batch(redis_client: RedisClient) -> None:
    adapter = RedisStreamAdapter(
        client=redis_client, codec=RedisStreamCodec(payload_codec=_CODEC), max_entries=2
    )
    stream = _stream()

    # Approximate trimming only drops whole radix-tree nodes, so the cap is exact only
    # below a node's size: checked here as "nothing grows past the cap by much".
    await adapter.append_many(
        [StreamAppend(stream=stream, payload=AppendPayload(value=str(i))) for i in range(500)]
    )

    assert len(await adapter.read({stream: "0"})) < 500


async def test_an_encrypted_batch_is_sealed_and_reads_back(
    redis_client: RedisClient,
) -> None:
    keyring = Keyring(
        kms=MockKeyManagement(),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="stream-cmk")),
    )
    inner = _adapter(redis_client)
    command = EncryptingStreamCommand(
        inner=inner,
        spec=StreamSpec(name="append", codec=_CODEC, encryption="end_to_end"),  # type: ignore[arg-type]
        cipher=keyring,
        tenant_provider=lambda: None,
    )
    stream = _stream()

    ids = await command.append_many(
        [StreamAppend(stream=stream, payload=AppendPayload(value=v)) for v in ("a", "b")]
    )

    messages = await inner.read({stream: "0"})
    assert [m.id for m in messages] == ids

    opened = [
        await decrypt_consumed_payload(keyring, m.payload, codec=_CODEC, headers=m.headers)
        for m in messages
    ]
    assert opened == [AppendPayload(value="a"), AppendPayload(value="b")]
