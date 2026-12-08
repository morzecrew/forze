"""A consumer of an end-to-end-encrypted route under ``reject`` that meets a plaintext message
takes the poison disposition and never calls the handler; under an allowance it delivers it."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    LegacyPlaintext,
    PlaintextAcceptance,
    PlaintextAcceptanceDepKey,
)
from forze.application.contracts.deps import Deps
from forze.application.contracts.inbox import InboxSpec
from forze.application.contracts.queue import QueueCommandDepKey, QueueMessage, QueueSpec
from forze.application.contracts.stream import OffsetReset, StreamMessage, StreamSpec
from forze.application.execution import DepsRegistry, ExecutionRuntime
from forze.base.primitives import utcnow
from forze.base.serialization import PydanticModelCodec
from forze_kits.integrations.consumer import CommitStreamGroupConsumer, QueueConsumer
from forze_mock import MockDepsModule
from forze_mock.adapters import (
    MockCommitStreamGroupAdminAdapter,
    MockState,
    MockStreamAdapter,
)
from tests.support.execution_context import context_from_modules

# ----------------------- #


class _Job(BaseModel):
    n: int


_CODEC = PydanticModelCodec(_Job)
_IDLE = timedelta(milliseconds=150)


def _declared(source: str, *, allowed: bool) -> PlaintextAcceptance:
    allow = (
        (LegacyPlaintext(source=source, until=utcnow() + timedelta(days=1), owner="o", reason="r"),)
        if allowed
        else ()
    )

    return PlaintextAcceptance(default="reject", allow=allow)


def _acceptance_module(declared: PlaintextAcceptance) -> Any:
    def module() -> Deps:
        return Deps.plain({PlaintextAcceptanceDepKey: declared})

    return module


# ....................... #


@pytest.mark.parametrize("allowed", [False, True], ids=["reject", "allowance"])
async def test_a_queue_consumer_judges_a_plaintext_message_by_its_gate(allowed: bool) -> None:
    sealed = QueueSpec(name="jobs", codec=_CODEC, encryption="end_to_end")  # type: ignore[arg-type]
    clear = QueueSpec(name="jobs", codec=_CODEC)
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            MockDepsModule(), _acceptance_module(_declared("queue:jobs", allowed=allowed))
        ).freeze()
    )
    received: list[int] = []

    async def handler(message: QueueMessage[_Job]) -> None:
        received.append(message.payload.n)

    async with runtime.scope():
        ctx = runtime.get_context()
        # A message enqueued before the route sealed: plaintext on the broker.
        command = ctx.deps.resolve_configurable(ctx, QueueCommandDepKey, clear, route=clear.name)
        await command.enqueue("jobs", _Job(n=7))

        run = await QueueConsumer(
            queue="jobs",
            queue_spec=sealed,
            handler=handler,
            inbox_spec=InboxSpec(name="jobs"),
            tx_route="mock",
        ).run(ctx, timeout=_IDLE)

    if allowed:
        assert (received, run.processed) == ([7], 1)
    else:
        # The queue's poison disposition: parked (dead-lettered), never handled.
        assert (received, run.processed, run.parked) == ([], 0, 1)


@pytest.mark.parametrize("allowed", [False, True], ids=["reject", "allowance"])
async def test_a_stream_consumer_judges_a_plaintext_message_by_its_gate(allowed: bool) -> None:
    sealed = StreamSpec(name="orders", codec=_CODEC, encryption="end_to_end")  # type: ignore[arg-type]
    state = MockState()
    ctx = context_from_modules(
        MockDepsModule(state=state, strict_tx=True),
        _acceptance_module(_declared("stream:orders", allowed=allowed)),
    )
    producer = MockStreamAdapter(state=state, namespace="orders", codec=_CODEC)
    admin = MockCommitStreamGroupAdminAdapter(stream=producer, state=state)
    await admin.ensure_group("g", ["orders"], start=OffsetReset.EARLIEST)
    # Appended before the route sealed: plaintext in the log.
    await producer.append("orders", _Job(n=7), key="k")
    received: list[int] = []

    async def handler(message: StreamMessage[_Job]) -> None:
        received.append(message.payload.n)

    run = await CommitStreamGroupConsumer(
        topics=["orders"],
        group="g",
        consumer="c",
        stream_spec=sealed,
        handler=handler,
        inbox_spec=InboxSpec(name="events"),
        tx_route="default",
    ).run(ctx, timeout=_IDLE)

    if allowed:
        assert (received, run.processed) == ([7], 1)
    else:
        # Decrypt-poison pauses the consumer at the message: never handled, never skipped.
        assert (received, run.processed, run.failed) == ([], 0, 1)
