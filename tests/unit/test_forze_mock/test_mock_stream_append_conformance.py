"""The in-memory stream against the shared batch-append battery — the oracle's leg.

The mock keeps the port's default ``append_many``, one ``append`` per item, so this leg is
also what pins the default every adapter that does not batch inherits.
"""

from __future__ import annotations

from itertools import count

import pytest

from forze.application.contracts.stream import StreamMessage
from forze.base.serialization import PydanticModelCodec
from forze_mock.adapters.stream import MockStreamAdapter
from forze_mock.state import MockState
from tests.support.stream_append_conformance import (
    STREAM_APPEND_BATTERY,
    AppendPayload,
    Check,
    StreamAppendHarness,
)

# ----------------------- #

pytestmark = pytest.mark.asyncio


@pytest.fixture
def harness() -> StreamAppendHarness:
    adapter: MockStreamAdapter[AppendPayload] = MockStreamAdapter(
        state=MockState(),
        namespace="append",
        codec=PydanticModelCodec(model_type=AppendPayload),
    )
    names = count()

    async def read(stream: str, limit: int) -> list[StreamMessage[AppendPayload]]:
        return await adapter.read({stream: "0"}, limit=limit)

    return StreamAppendHarness(
        command=adapter,
        read=read,
        new_stream=lambda: f"stream-{next(names)}",
        backend="mock",
    )


@pytest.mark.conformance(plane="stream_append", engine="mock")
@pytest.mark.parametrize("check", STREAM_APPEND_BATTERY, ids=lambda check: check.__name__)
async def test_stream_append_battery(check: Check, harness: StreamAppendHarness) -> None:
    await check(harness)
