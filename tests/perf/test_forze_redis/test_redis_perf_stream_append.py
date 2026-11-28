"""What one round trip saves a burst of stream appends.

Perf tier (``@pytest.mark.perf``): excluded from ``just test``; run via ``just perf``.

What is measured: :data:`_SENDS` messages spread over :data:`_STREAMS` streams, appended
by a loop of ``append`` (one ``XADD`` round trip each) and by one ``append_many`` (one
``MULTI``/``EXEC``). The gap is mostly round trips, so it widens with network latency; a
local container is its floor.

Run only these benchmarks::

    just perf tests/perf/test_forze_redis/test_redis_perf_stream_append.py
"""

from uuid import uuid4

import pytest
import pytest_asyncio
from pydantic import BaseModel

pytest.importorskip("redis")

from forze.application.contracts.stream import StreamAppend
from forze.base.serialization import PydanticModelCodec
from forze_redis.adapters import RedisStreamAdapter, RedisStreamCodec
from forze_redis.kernel.client import RedisClient

# ----------------------- #

_SENDS = 672
_STREAMS = 32


class _Command(BaseModel):
    table: int
    seq: int


@pytest_asyncio.fixture
async def batch(
    redis_client: RedisClient,
) -> tuple[RedisStreamAdapter[_Command], list[StreamAppend[_Command]]]:
    adapter = RedisStreamAdapter(
        client=redis_client,
        codec=RedisStreamCodec(payload_codec=PydanticModelCodec(model_type=_Command)),
        max_entries=10_000,
    )
    prefix = f"perf:append:{uuid4().hex[:8]}"
    items = [
        StreamAppend(stream=f"{prefix}:{i % _STREAMS}", payload=_Command(table=i % _STREAMS, seq=i))
        for i in range(_SENDS)
    ]

    return adapter, items


@pytest.mark.perf
@pytest.mark.asyncio
async def test_redis_stream_append_looped_benchmark(async_benchmark, batch) -> None:
    adapter, items = batch

    async def run() -> None:
        for item in items:
            await adapter.append(item.stream, item.payload)

    await async_benchmark(run)


@pytest.mark.perf
@pytest.mark.asyncio
async def test_redis_stream_append_many_benchmark(async_benchmark, batch) -> None:
    adapter, items = batch

    async def run() -> None:
        await adapter.append_many(items)

    await async_benchmark(run)
