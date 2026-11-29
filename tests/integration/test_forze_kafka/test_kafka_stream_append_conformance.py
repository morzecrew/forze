"""Kafka topics against the shared batch-append battery.

The Kafka producer keeps the port's default ``append_many`` (one ``send_and_wait`` per
item), so this leg proves the default reads back the same on a real broker, Apache Kafka
and Redpanda both.
"""

from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import uuid4

import pytest
import pytest_asyncio

from forze.application.contracts.stream import StreamMessage
from forze.base.serialization import PydanticModelCodec
from forze_kafka.adapters import (
    KafkaCommitStreamGroupAdapter,
    KafkaCommitStreamGroupAdminAdapter,
    KafkaStreamCodec,
    KafkaStreamCommandAdapter,
)
from forze_kafka.kernel.client import KafkaClient
from tests.support.stream_append_conformance import (
    STREAM_APPEND_BATTERY,
    AppendPayload,
    Check,
    StreamAppendHarness,
)

# ----------------------- #

_TOPICS_PER_CHECK = 2
"""No check uses more streams than this."""


def _codec() -> KafkaStreamCodec[AppendPayload]:
    return KafkaStreamCodec(payload_codec=PydanticModelCodec(model_type=AppendPayload))


@pytest_asyncio.fixture
async def harness(
    kafka_client: KafkaClient,
    admin: KafkaCommitStreamGroupAdminAdapter,
) -> AsyncIterator[StreamAppendHarness]:
    producer = KafkaStreamCommandAdapter(
        client=kafka_client,
        codec=_codec(),
        namespace="",
        tenant_aware=False,
        tenant_provider=lambda: None,
    )
    consumer = KafkaCommitStreamGroupAdapter(
        client=kafka_client,
        codec=_codec(),
        namespace="",
        tenant_aware=False,
        tenant_provider=lambda: None,
        auto_offset_reset="earliest",
    )

    # One partition each, so a topic's offsets are its whole order.
    topics = [f"it-append-{uuid4().hex[:8]}" for _ in range(_TOPICS_PER_CHECK)]

    for topic in topics:
        await admin.ensure_topic(topic, partitions=1)

    async def read(topic: str, limit: int) -> list[StreamMessage[AppendPayload]]:
        group = f"g-{uuid4().hex[:8]}"
        out: list[StreamMessage[AppendPayload]] = []

        for _ in range(20):
            out.extend(await consumer.read(group, "m1", [topic], timeout=timedelta(seconds=1)))

            if len(out) >= limit:
                break

        return out[:limit]

    yield StreamAppendHarness(
        command=producer,
        read=read,
        new_stream=topics.pop,
        backend="kafka",
    )


@pytest.mark.conformance(plane="stream_append", engine="kafka")
@pytest.mark.parametrize("check", STREAM_APPEND_BATTERY, ids=lambda check: check.__name__)
async def test_stream_append_battery(check: Check, harness: StreamAppendHarness) -> None:
    await check(harness)
