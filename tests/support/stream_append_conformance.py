"""Shared ``StreamCommandPort.append_many`` conformance battery.

``append_many`` exists to put many messages on many streams in fewer round trips, and it is
only safe to swap for a loop of ``append`` calls if it is the same loop to every reader:

- the ids come back in input order, one per item, so a caller can pair them up;
- each stream receives its items in input order, interleaved with other streams or not;
- an item reads back exactly as ``append`` with the same arguments would have written it:
  payload, type, key and headers;
- a batch lands after what the stream already held.

A backend that batches natively (Redis pipelines the batch in one ``MULTI``/``EXEC``) and
one that keeps the port's default loop (the mock, Kafka) reach these by different code, so
the same checks run against each. How a batch fails is backend-specific and documented on
each adapter, so it is pinned by the backends' own tests, not here.

Used by:

- ``tests/unit/test_forze_mock/test_mock_stream_append_conformance.py`` (the oracle)
- ``tests/integration/test_forze_redis/test_redis_stream_append_conformance.py``
- ``tests/integration/test_forze_kafka/test_kafka_stream_append_conformance.py``
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import attrs
from pydantic import BaseModel

from forze.application.contracts.stream import StreamAppend, StreamCommandPort, StreamMessage

# ----------------------- #


class AppendPayload(BaseModel):
    """The payload every leg's codec carries."""

    value: str


@attrs.define(slots=True, kw_only=True, frozen=True)
class StreamAppendHarness:
    """One backend's seam for the batch-append battery."""

    command: StreamCommandPort[AppendPayload]
    """The command port under test."""

    read: Callable[[str, int], Awaitable[list[StreamMessage[AppendPayload]]]]
    """Read back the first *count* messages of a stream, oldest first.

    A seam because reading is not part of the command port: Redis and the mock read with
    their query port, Kafka through a consumer group."""

    new_stream: Callable[[], str]
    """A stream name no other check uses."""

    backend: str
    """Label used in assertion messages."""


Check = Callable[[StreamAppendHarness], Awaitable[None]]
"""One battery check."""


def _item(stream: str, value: str, **kwargs: Any) -> StreamAppend[AppendPayload]:
    return StreamAppend(stream=stream, payload=AppendPayload(value=value), **kwargs)


# ....................... #


async def check_ids_come_back_in_input_order_and_each_stream_keeps_it(
    h: StreamAppendHarness,
) -> None:
    a, b = h.new_stream(), h.new_stream()
    items = [_item(a, "a1"), _item(b, "b1"), _item(a, "a2"), _item(b, "b2"), _item(a, "a3")]

    ids = await h.command.append_many(items)

    # Ids are per stream: Redis gives two streams the same id within one millisecond.
    assert len(ids) == len(items), h.backend

    on_a = await h.read(a, 3)
    on_b = await h.read(b, 2)

    assert [m.payload.value for m in on_a] == ["a1", "a2", "a3"], h.backend
    assert [m.payload.value for m in on_b] == ["b1", "b2"], h.backend
    assert [m.id for m in on_a] == [ids[0], ids[2], ids[4]], h.backend
    assert [m.id for m in on_b] == [ids[1], ids[3]], h.backend


async def check_an_item_reads_back_as_append_writes_it(h: StreamAppendHarness) -> None:
    one, batched = h.new_stream(), h.new_stream()
    metadata: dict[str, Any] = {"type": "placed", "key": "order-7", "headers": {"trace": "t-1"}}

    await h.command.append(one, AppendPayload(value="x"), **metadata)
    await h.command.append_many([_item(batched, "x", **metadata)])

    (single,) = await h.read(one, 1)
    (in_batch,) = await h.read(batched, 1)

    assert in_batch.payload == single.payload, h.backend
    assert in_batch.type == single.type == "placed", h.backend
    assert in_batch.key == single.key, h.backend
    assert dict(in_batch.headers) == dict(single.headers), h.backend
    assert in_batch.headers.get("trace") == "t-1", h.backend


async def check_a_batch_lands_after_what_the_stream_held(h: StreamAppendHarness) -> None:
    stream = h.new_stream()

    await h.command.append(stream, AppendPayload(value="before"))
    await h.command.append_many([_item(stream, "first"), _item(stream, "second")])

    messages = await h.read(stream, 3)

    assert [m.payload.value for m in messages] == ["before", "first", "second"], h.backend


async def check_an_empty_batch_appends_nothing(h: StreamAppendHarness) -> None:
    assert await h.command.append_many([]) == [], h.backend


# ....................... #

STREAM_APPEND_BATTERY: tuple[Check, ...] = (
    check_ids_come_back_in_input_order_and_each_stream_keeps_it,
    check_an_item_reads_back_as_append_writes_it,
    check_a_batch_lands_after_what_the_stream_held,
    check_an_empty_batch_appends_nothing,
)
