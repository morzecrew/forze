"""Cancellation during RabbitMQ close must not lose pending deliveries or the connection."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("aio_pika")

from forze.base.exceptions import CoreException
from forze_rabbitmq.kernel.client import RabbitMQClient, RabbitMQConfig
from forze_rabbitmq.kernel.client import client as rmq_module

# ----------------------- #


class _PendingMessage:
    def __init__(self, message_id: str, *, hang_first: bool = False) -> None:
        self.message_id = message_id
        self.hang_first = hang_first
        self.nack_calls: list[bool] = []
        self.started = None  # asyncio.Event, set by the test

    async def nack(self, requeue: bool = True) -> None:
        self.nack_calls.append(requeue)
        if self.hang_first and len(self.nack_calls) == 1:
            assert self.started is not None
            self.started.set()
            await asyncio.Event().wait()


class _CloseRaw:
    def __init__(self, message_id: str) -> None:
        self.message_id = message_id
        self.body = message_id.encode()
        self.content_type = "application/json"
        self.content_encoding = None
        self.priority = None
        self.correlation_id = None
        self.reply_to = None
        self.expiration = None
        self.timestamp = None
        self.type = None
        self.user_id = None
        self.app_id = None
        self.headers: dict[str, Any] = {}
        self.ack_calls = 0
        self.acked = False

    async def ack(self) -> None:
        self.ack_calls += 1
        self.acked = True


class _Channel:
    is_closed = False

    def __init__(self) -> None:
        self.closed = False

    async def set_qos(self, prefetch_count: int) -> None:
        del prefetch_count

    async def close(self) -> None:
        self.closed = True


class _Connection:
    is_closed = False

    def __init__(self, *, hang_first: bool = False) -> None:
        self.hang_first = hang_first
        self.calls = 0
        self.started = None
        self.release = None

    async def close(self) -> None:
        self.calls += 1
        if self.hang_first and self.calls == 1:
            assert self.started is not None and self.release is not None
            self.started.set()

            await self.release.wait()
        self.is_closed = True


class _ReopenConnection:
    is_closed = False

    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        return _Channel()


def _client_with_pending(messages: list[_PendingMessage]) -> RabbitMQClient:
    client = RabbitMQClient()
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    pending = client._RabbitMQClient__pending  # type: ignore[attr-defined]
    for message in messages:
        pending[message.message_id] = ("q", message)
    return client


async def _cancel_close(client: RabbitMQClient, started: Any) -> None:

    task = asyncio.create_task(client.close())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def _forgotten_once(owners: list[Any]) -> Any:
    assert len(owners) == 1
    owner = owners[0]
    assert not isinstance(owner, int)
    assert type(owner).__name__ == "_RMQGeneration"
    return owner


def _mark_published(
    client: RabbitMQClient,
    raw: Any,
    *,
    queue: str = "q",
) -> Any:
    owner = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    entry = rmq_module._PendingDelivery(
        queue=queue,
        raw=raw,
        connection_generation=owner,
        pending_generation=owner.pending_generation,
        published=True,
    )
    client._RabbitMQClient__pending[raw.message_id] = entry  # type: ignore[attr-defined]
    return entry


def _add_unsettled_delivery(client: RabbitMQClient) -> Any:
    owner = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    assert owner is not None
    raw = _CloseRaw("unsettled")
    client._RabbitMQClient__pending[raw.message_id] = rmq_module._PendingDelivery(  # type: ignore[attr-defined]
        queue="q",
        raw=raw,
        connection_generation=owner,
        pending_generation=owner.pending_generation,
    )
    return owner


# ----------------------- #


@pytest.mark.asyncio
async def test_cancelled_nack_keeps_pending_deliveries_for_second_close() -> None:

    slow = _PendingMessage("slow", hang_first=True)
    fast = _PendingMessage("fast")
    slow.started = asyncio.Event()
    client = _client_with_pending([slow, fast])

    await _cancel_close(client, slow.started)

    assert set(client._RabbitMQClient__pending) == {"slow", "fast"}  # type: ignore[attr-defined]

    await client.close()

    assert slow.nack_calls.count(True) >= 2
    assert fast.nack_calls.count(True) >= 1
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cancelled_counted_requeue_keeps_pending_deliveries_for_second_close() -> None:

    client = _client_with_pending([_PendingMessage("a"), _PendingMessage("b")])
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]

    started = asyncio.Event()
    calls = 0

    async def requeue(queue: str, raws: list[Any], **kwargs: Any) -> list[bool]:
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            await asyncio.Event().wait()
        on_published = kwargs.get("on_published")
        if on_published is not None:
            for raw in raws:
                on_published(raw)
        return [True for _ in raws]

    client._RabbitMQClient__requeue_counted = requeue  # type: ignore[attr-defined]

    await _cancel_close(client, started)

    assert set(client._RabbitMQClient__pending) == {"a", "b"}  # type: ignore[attr-defined]

    await client.close()

    assert calls == 2
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cancelled_connection_close_keeps_connection_for_second_close() -> None:

    client = RabbitMQClient()
    connection = _Connection(hang_first=True)
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    await _cancel_close(client, connection.started)

    assert client._RabbitMQClient__connection is connection  # type: ignore[attr-defined]

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not retry.done()

    connection.release.set()
    await retry

    assert connection.calls == 1
    assert connection.is_closed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cancelled_connection_close_keeps_delivery_registered_during_await() -> None:

    client = RabbitMQClient()
    connection = _Connection(hang_first=True)
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    task = asyncio.create_task(client.close())
    await connection.started.wait()

    # A concurrent receive registers a delivery while the close awaits the connection.
    late = _PendingMessage("late")
    client._RabbitMQClient__pending["late"] = ("q", late)  # type: ignore[attr-defined]
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert set(client._RabbitMQClient__pending) == {"late"}  # type: ignore[attr-defined]

    connection.release.set()
    await client.close()

    assert late.nack_calls == [True]
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


class _Guard:
    def __init__(self) -> None:
        self.forgotten: list[int] = []

    def forget(self, owner: int) -> None:
        self.forgotten.append(owner)


class _LateConnection:
    """Mimic aio-pika: detach transport before awaiting; a repeat close returns at once."""

    is_closed = False

    def __init__(self) -> None:
        self.calls = 0
        self.started = None
        self.release = None
        self.completed = False
        self._closing = False
        self._transport_detached = False

    async def close(self) -> None:
        self.calls += 1

        if self._closing or self._transport_detached:
            return

        self._closing = True
        self._transport_detached = True
        assert self.started is not None and self.release is not None
        self.started.set()

        try:
            await self.release.wait()
            self.completed = True
            self.is_closed = True
        finally:
            self._closing = False


class _ClosedEarlyConnection(_LateConnection):
    """Mimic a driver that marks the connection closed before release concludes."""

    async def close(self) -> None:
        if self.calls == 0:
            self.is_closed = True
        await super().close()


@pytest.mark.asyncio
async def test_retried_close_waits_for_interrupted_connection_release() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _LateConnection()
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    task = asyncio.create_task(client.close())
    await connection.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert client._RabbitMQClient__connection is connection  # type: ignore[attr-defined]
    assert guard.forgotten == []

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not retry.done()

    connection.release.set()
    await retry

    assert connection.completed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]
    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_retry_keeps_guard_while_closed_early_connection_releases() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _ClosedEarlyConnection()
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    await _cancel_close(client, connection.started)
    assert connection.is_closed is True
    assert guard.forgotten == []

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    retry.cancel()
    with pytest.raises(asyncio.CancelledError):
        await retry

    assert guard.forgotten == []
    assert client._RabbitMQClient__connection is connection  # type: ignore[attr-defined]

    connection.release.set()
    await client.close()

    assert connection.completed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]
    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_close_drains_retained_old_connection_task_before_closing_replacement() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    old = _LateConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    client._RabbitMQClient__connection = old  # type: ignore[attr-defined]

    await _cancel_close(client, old.started)

    replacement = _Connection()
    client._RabbitMQClient__connection = replacement  # type: ignore[attr-defined]
    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    retry.cancel()
    with pytest.raises(asyncio.CancelledError):
        await retry

    assert guard.forgotten == []
    assert replacement.calls == 0
    assert client._RabbitMQClient__connection is replacement  # type: ignore[attr-defined]

    old.release.set()
    await client.close()

    assert old.completed is True
    assert replacement.calls == 1
    assert replacement.is_closed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]
    assert len(guard.forgotten) == 2
    assert guard.forgotten[0] is not guard.forgotten[1]


@pytest.mark.asyncio
async def test_reopen_after_close_purges_delivery_registered_during_connection_close() -> None:
    client = RabbitMQClient()
    connection = _Connection(hang_first=True)
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    closing = asyncio.create_task(client.close())
    await connection.started.wait()
    late = _PendingMessage("late")
    client._RabbitMQClient__pending["late"] = ("q", late)  # type: ignore[attr-defined]
    connection.release.set()
    await closing

    client._RabbitMQClient__connection = _ReopenConnection()  # type: ignore[attr-defined]
    await client._RabbitMQClient__require_pending_channel()  # type: ignore[attr-defined]

    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


class _RacingPending(_PendingMessage):
    def __init__(
        self, message_id: str, replacement: _PendingMessage, client: RabbitMQClient
    ) -> None:
        super().__init__(message_id)
        self.replacement = replacement
        self.client = client

    async def nack(self, requeue: bool = True) -> None:
        await super().nack(requeue=requeue)
        owner = self.client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
        self.client._RabbitMQClient__pending[self.message_id] = rmq_module._PendingDelivery(  # type: ignore[attr-defined]
            queue="q",
            raw=self.replacement,
            connection_generation=owner,
            pending_generation=owner.pending_generation,
        )


@pytest.mark.asyncio
async def test_close_drops_only_snapshotted_delivery_by_identity() -> None:
    client = RabbitMQClient()
    replacement = _PendingMessage("same")
    old = _RacingPending("same", replacement, client)
    client._RabbitMQClient__pending_channel = _FailOnceChannel(  # type: ignore[attr-defined]
        RuntimeError("channel close failed")
    )
    client._RabbitMQClient__pending["same"] = ("q", old)  # type: ignore[attr-defined]

    await client.close()

    entry = client._RabbitMQClient__pending["same"]  # type: ignore[attr-defined]
    assert entry.queue == "q"
    assert entry.raw is replacement


@pytest.mark.asyncio
async def test_counted_close_cleanup_drops_only_snapshotted_delivery_by_identity() -> None:
    client = RabbitMQClient()
    replacement = _PendingMessage("same")
    old = _PendingMessage("same")
    client._RabbitMQClient__pending_channel = _FailOnceChannel(  # type: ignore[attr-defined]
        RuntimeError("channel close failed")
    )
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending["same"] = ("q", old)  # type: ignore[attr-defined]

    async def requeue(queue: str, raws: list[Any], **kwargs: Any) -> list[bool]:
        owner = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
        client._RabbitMQClient__pending["same"] = rmq_module._PendingDelivery(  # type: ignore[attr-defined]
            queue="q",
            raw=replacement,
            connection_generation=owner,
            pending_generation=owner.pending_generation,
        )
        return [True for _ in raws]

    client._RabbitMQClient__requeue_counted = requeue  # type: ignore[attr-defined]

    await client.close()

    entry = client._RabbitMQClient__pending["same"]  # type: ignore[attr-defined]
    assert entry.queue == "q"
    assert entry.raw is replacement


class _PublishExchange:
    def __init__(self) -> None:
        self.published: list[bytes] = []

    async def publish(self, message: Any, routing_key: str) -> None:
        self.published.append(message.body)


class _HangingPublishExchange(_PublishExchange):
    def __init__(self) -> None:
        super().__init__()
        self.calls = 0
        self.hang = True
        self.started = asyncio.Event()

    async def publish(self, message: Any, routing_key: str) -> None:
        self.calls += 1
        if self.hang and self.calls == 2:
            self.started.set()
            await asyncio.Event().wait()
        await super().publish(message, routing_key)


class _FailingPublishExchange(_PublishExchange):
    def __init__(self, *, fail_bodies: set[bytes], mutate: Any = None) -> None:
        super().__init__()
        self.fail_bodies = fail_bodies
        self.mutate = mutate

    async def publish(self, message: Any, routing_key: str) -> None:
        if self.mutate is not None:
            mutate = self.mutate
            self.mutate = None
            mutate()
        if message.body in self.fail_bodies:
            raise RuntimeError("publish failed")
        await super().publish(message, routing_key)


class _PublishChannel:
    is_closed = False

    def __init__(self, exchange: _PublishExchange) -> None:
        self.default_exchange = exchange


class _AckHangingRaw:
    def __init__(self, message_id: str, both_started: Any, ack_calls: list[int]) -> None:
        self.message_id = message_id
        self.body = message_id.encode()
        self.content_type = "application/json"
        self.content_encoding = None
        self.priority = None
        self.correlation_id = None
        self.reply_to = None
        self.expiration = None
        self.timestamp = None
        self.type = None
        self.user_id = None
        self.app_id = None
        self.headers: dict[str, Any] = {}
        self.both_started = both_started
        self.ack_calls = ack_calls
        self.acked = False
        self.first_ack = asyncio.Event()

    async def ack(self) -> None:
        self.ack_calls[0] += 1
        if self.ack_calls[0] >= 2:
            self.both_started.set()
        if not self.first_ack.is_set():
            self.first_ack.set()
            await asyncio.Event().wait()
        self.acked = True


@pytest.mark.asyncio
async def test_cancelled_counted_ack_does_not_republish_on_retry() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]

    both_started = asyncio.Event()
    ack_calls = [0]
    raws = [
        _AckHangingRaw("a", both_started, ack_calls),
        _AckHangingRaw("b", both_started, ack_calls),
    ]
    for raw in raws:
        client._RabbitMQClient__pending[raw.message_id] = ("q", raw)  # type: ignore[attr-defined]

    exchange = _PublishExchange()
    channel = _PublishChannel(exchange)

    @asynccontextmanager
    async def _channel() -> AsyncIterator[_PublishChannel]:
        yield channel

    client.channel = _channel  # type: ignore[method-assign, assignment]

    task = asyncio.create_task(client.close())
    await both_started.wait()
    assert exchange.published == [b"a", b"b"]
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    await client.close()

    assert exchange.published == [b"a", b"b"]
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


def _use_publish_channel(client: RabbitMQClient, exchange: _PublishExchange) -> None:
    channel = _PublishChannel(exchange)

    @asynccontextmanager
    async def _channel() -> AsyncIterator[_PublishChannel]:
        yield channel

    client.channel = _channel  # type: ignore[method-assign, assignment]


@pytest.mark.asyncio
async def test_retried_counted_close_acks_recorded_originals_without_republishing() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    first = _CloseRaw("a")
    second = _CloseRaw("b")
    client._RabbitMQClient__pending["a"] = ("q", first)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending["b"] = ("q", second)  # type: ignore[attr-defined]
    exchange = _HangingPublishExchange()
    _use_publish_channel(client, exchange)

    task = asyncio.create_task(client.close())
    await exchange.started.wait()
    assert exchange.published == [b"a"]
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert first.acked is False
    exchange.hang = False
    await client.close()

    assert exchange.published == [b"a", b"b"]
    assert first.acked is True
    assert second.acked is True
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_counted_close_keeps_failed_republish_pending_for_retry() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _FailOnceChannel(  # type: ignore[attr-defined]
        RuntimeError("channel close failed")
    )
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    ok = _CloseRaw("ok")
    failed = _CloseRaw("fail")
    client._RabbitMQClient__pending["ok"] = ("q", ok)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending["fail"] = ("q", failed)  # type: ignore[attr-defined]
    exchange = _FailingPublishExchange(fail_bodies={b"fail"})
    _use_publish_channel(client, exchange)

    await client.close()

    assert set(client._RabbitMQClient__pending) == {"fail"}  # type: ignore[attr-defined]
    assert ok.acked is True
    assert failed.acked is False

    exchange.fail_bodies.clear()
    await client.close()

    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert failed.acked is True
    assert exchange.published == [b"ok", b"fail"]


@pytest.mark.asyncio
@pytest.mark.parametrize("replacement", [False, True])
async def test_counted_close_clears_progress_when_pending_entry_missing_or_replaced(
    replacement: bool,
) -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _FailOnceChannel(  # type: ignore[attr-defined]
        RuntimeError("channel close failed")
    )
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    original = _CloseRaw("same")
    new = _CloseRaw("same")
    client._RabbitMQClient__pending["same"] = ("q", original)  # type: ignore[attr-defined]

    def replace_pending() -> None:
        if replacement:
            client._RabbitMQClient__pending["same"] = ("q", new)  # type: ignore[attr-defined]
        else:
            del client._RabbitMQClient__pending["same"]  # type: ignore[attr-defined]

    exchange = _FailingPublishExchange(fail_bodies=set(), mutate=replace_pending)
    _use_publish_channel(client, exchange)

    await client.close()

    assert original.acked is True
    expected = {"same": ("q", new)} if replacement else {}
    assert client._RabbitMQClient__pending == expected  # type: ignore[attr-defined]


class _FailOnceConnection:
    is_closed = False

    def __init__(self, failure: BaseException, *, failures: int = 1) -> None:
        self.failure = failure
        self.failures = failures
        self.calls = 0

    async def close(self) -> None:
        self.calls += 1

        if self.calls <= self.failures:
            raise self.failure

        self.is_closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [lambda: asyncio.CancelledError(), lambda: RuntimeError("close failed")],
    ids=["cancelled", "error"],
)
async def test_failed_connection_close_is_retried_by_second_close(failure: Any) -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _FailOnceConnection(failure())
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    await client.close()

    assert connection.calls == 1
    assert connection.is_closed is False
    assert client._RabbitMQClient__connection is connection  # type: ignore[attr-defined]
    assert any(
        handle.resource is connection
        for handle in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]
    )
    assert guard.forgotten == []

    await client.close()

    assert connection.calls == 2
    assert connection.is_closed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]
    assert client._RabbitMQClient__connection_handles == []  # type: ignore[attr-defined]
    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_failed_old_connection_close_is_retried_before_replacement() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    old = _FailOnceConnection(asyncio.CancelledError(), failures=2)
    client._RabbitMQClient__connection = old  # type: ignore[attr-defined]

    await client.close()
    assert old.calls == 1
    assert old.is_closed is False

    replacement = _Connection()
    client._RabbitMQClient__connection = replacement  # type: ignore[attr-defined]
    await client.close()

    # A predecessor failure must not skip closing the healthy replacement; both
    # handles stay retained until each release confirms.
    assert old.calls == 2
    assert old.is_closed is False
    assert replacement.calls == 1
    assert replacement.is_closed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]
    assert _forgotten_once(guard.forgotten)

    await client.close()

    assert old.calls == 3
    assert old.is_closed is True
    assert replacement.calls == 1
    assert client._RabbitMQClient__connection_handles == []  # type: ignore[attr-defined]
    assert len(guard.forgotten) == 2


class _FailOnceChannel:
    is_closed = False

    def __init__(self, failure: BaseException) -> None:
        self.failure = failure
        self.calls = 0

    async def close(self) -> None:
        self.calls += 1

        if self.calls == 1:
            raise self.failure

        self.is_closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "raises"),
    [
        (lambda: asyncio.CancelledError(), True),
        (lambda: RuntimeError("channel close failed"), False),
    ],
    ids=["cancelled", "error"],
)
async def test_failed_pending_channel_close_is_retried_without_connection(
    failure: Any,
    raises: bool,
) -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    channel = _FailOnceChannel(failure())
    client._RabbitMQClient__pending_channel = channel  # type: ignore[attr-defined]

    if raises:
        with pytest.raises(asyncio.CancelledError):
            await client.close()
    else:
        await client.close()

    assert channel.calls == 1
    assert channel.is_closed is False
    assert client._RabbitMQClient__pending_channel is channel  # type: ignore[attr-defined]
    assert guard.forgotten == []

    await client.close()

    assert channel.calls == 2
    assert channel.is_closed is True
    assert client._RabbitMQClient__pending_channel is None  # type: ignore[attr-defined]
    assert _forgotten_once(guard.forgotten)


class _EvidenceGuard:
    def __init__(self, evidence: object) -> None:
        self.evidence = evidence
        self.forgotten: list[int] = []

    def forget(self, owner: int) -> None:
        self.forgotten.append(owner)


@pytest.mark.asyncio
async def test_retired_guard_cleanup_keeps_active_evidence() -> None:
    evidence = object()
    active = _EvidenceGuard(evidence)
    shared = _EvidenceGuard(evidence)
    stale = _EvidenceGuard(object())
    client = RabbitMQClient()
    client._RabbitMQClient__guard = active  # type: ignore[attr-defined]
    generation = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    assert generation is not None
    generation.bind(shared)

    await client.close()

    assert _forgotten_once(active.forgotten) is generation
    assert _forgotten_once(shared.forgotten) is generation
    assert stale.forgotten == []


class _ReadyWhileClosingConnection(_LateConnection):
    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        return _Channel()


class _ReplacementConnection(_Connection):
    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        return _Channel()


@pytest.mark.asyncio
async def test_cancelled_close_marks_connection_not_ready_and_initialize_rebuilds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    connection = _ReadyWhileClosingConnection()
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]
    replacement = _ReplacementConnection()
    connect = AsyncMock(return_value=replacement)
    monkeypatch.setattr(rmq_module, "connect_robust", connect)

    await _cancel_close(client, connection.started)

    try:
        _, healthy = await client.health()
        assert healthy is False

        with pytest.raises(CoreException):
            await client.channel().__aenter__()

        await client.initialize("amqp://replacement.example/")

        assert connect.await_count == 1
        assert client._RabbitMQClient__connection is replacement  # type: ignore[attr-defined]
    finally:
        connection.release.set()
        await client.close()


@pytest.mark.asyncio
async def test_replacement_connection_does_not_dispose_predecessor_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    old = _ClosedEarlyConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    client._RabbitMQClient__connection = old  # type: ignore[attr-defined]

    closing = asyncio.create_task(client.close())
    await old.started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    original = _CloseRaw("old")
    client._RabbitMQClient__pending["old"] = ("old-queue", original)  # type: ignore[attr-defined]

    replacement = _ReplacementConnection()
    connect = AsyncMock(return_value=replacement)
    monkeypatch.setattr(rmq_module, "connect_robust", connect)
    await client.initialize("amqp://replacement.example/")

    assert connect.await_count == 1
    # Predecessor pending stays bound to the old connection until its release confirms.
    entry = client._RabbitMQClient__pending["old"]  # type: ignore[attr-defined]
    assert entry.queue == "old-queue"
    assert entry.raw is original
    assert entry.connection_generation is not client._RabbitMQClient__active  # type: ignore[attr-defined]

    exchange = _PublishExchange()
    _use_publish_channel(client, exchange)
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    retry = asyncio.create_task(client.close())

    try:
        await asyncio.sleep(0.05)
        assert exchange.published == []

    finally:
        retry.cancel()
        with pytest.raises(asyncio.CancelledError):
            await retry

        old.release.set()

        for _ in range(50):
            await asyncio.sleep(0)

            if not client._RabbitMQClient__pending:  # type: ignore[attr-defined]
                break

        assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


class _AckFailOnceRaw(_CloseRaw):
    def __init__(self, message_id: str) -> None:
        super().__init__(message_id)
        self.ack_calls = 0

    async def ack(self) -> None:
        self.ack_calls += 1

        if self.ack_calls == 1:
            raise RuntimeError("ack failed")

        self.acked = True


@pytest.mark.asyncio
async def test_counted_close_drops_published_delivery_when_ack_fails() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    channel = _FailOnceChannel(RuntimeError("channel close failed"))
    client._RabbitMQClient__pending_channel = channel  # type: ignore[attr-defined]
    raw = _AckFailOnceRaw("a")
    client._RabbitMQClient__pending["a"] = ("q", raw)  # type: ignore[attr-defined]
    exchange = _PublishExchange()
    _use_publish_channel(client, exchange)
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]

    await client.close()

    # Publish confirmation is terminal for retention; a failed original ack is a
    # duplicate-suppression loss, never a permanently pending entry.
    assert exchange.published == [b"a"]
    assert raw.ack_calls == 1
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]

    await client.close()

    assert raw.ack_calls == 1
    assert exchange.published == [b"a"]
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


class _FailNackRaw(_CloseRaw):
    def __init__(self, message_id: str) -> None:
        super().__init__(message_id)
        self.nack_calls: list[bool] = []

    async def nack(self, requeue: bool = True) -> None:
        self.nack_calls.append(requeue)
        raise RuntimeError("nack failed")


@pytest.mark.asyncio
@pytest.mark.parametrize("counting", [False, True], ids=["plain", "counted"])
async def test_completed_close_clears_pending_after_failed_disposition(
    counting: bool,
) -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    client._RabbitMQClient__connection = _Connection()  # type: ignore[attr-defined]

    if counting:
        client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
        client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
        raw = _CloseRaw("bad")
        _use_publish_channel(client, _FailingPublishExchange(fail_bodies={b"bad"}))
    else:
        raw = _FailNackRaw("bad")

    client._RabbitMQClient__pending["bad"] = ("q", raw)  # type: ignore[attr-defined]

    await client.close()

    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_public_nack_does_not_republish_delivery_recorded_by_interrupted_close() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    both_started = asyncio.Event()
    ack_calls = [0]
    raws = [
        _AckHangingRaw("a", both_started, ack_calls),
        _AckHangingRaw("b", both_started, ack_calls),
    ]

    for raw in raws:
        client._RabbitMQClient__pending[raw.message_id] = ("q", raw)  # type: ignore[attr-defined]

    exchange = _PublishExchange()
    _use_publish_channel(client, exchange)
    closing = asyncio.create_task(client.close())
    await both_started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    assert exchange.published == [b"a", b"b"]

    nacked = await client.nack("q", ["a"], requeue=True)

    assert exchange.published == [b"a", b"b"]
    assert nacked == 1
    assert set(client._RabbitMQClient__pending) == {"b"}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_public_nack_drops_published_delivery_when_ack_fails() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    raw = _AckFailOnceRaw("a")
    _mark_published(client, raw)
    exchange = _PublishExchange()
    _use_publish_channel(client, exchange)

    # Once a copy was published, the original ack only suppresses a duplicate;
    # its failure never resurrects republish eligibility or retention.
    assert await client.nack("q", ["a"], requeue=True) == 1
    assert exchange.published == []
    assert raw.ack_calls == 1
    assert raw.acked is False
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]

    assert await client.nack("q", ["a"], requeue=True) == 0


@pytest.mark.asyncio
async def test_background_connection_close_completion_forgets_active_guard() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _LateConnection()
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    await _cancel_close(client, connection.started)

    assert guard.forgotten == []

    connection.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert connection.completed is True
    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_pending_clear_keeps_then_releases_guard() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _Connection()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]
    generation = _add_unsettled_delivery(client)
    lock = client._RabbitMQClient__pending_channel_lock  # type: ignore[attr-defined]
    await lock.acquire()

    try:
        closing = asyncio.create_task(client.close())

        for _ in range(50):
            await asyncio.sleep(0)

            purge = generation.ledger.get(generation.purge_key)

            if purge is not None and purge.task is not None:
                break

        assert connection.is_closed is True
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing

        assert guard.forgotten == []
        assert client._RabbitMQClient__connection_handles == []  # type: ignore[attr-defined]
        assert generation.ledger.has_live("pending-purge")
    finally:
        lock.release()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert _forgotten_once(guard.forgotten)
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cancelled_pending_clear_after_guard_forgotten_does_not_defer() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _Connection()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]
    _add_unsettled_delivery(client)
    lock = client._RabbitMQClient__pending_channel_lock  # type: ignore[attr-defined]
    await lock.acquire()

    try:
        closing = asyncio.create_task(client.close())

        for _ in range(50):
            await asyncio.sleep(0)

            purge = client._RabbitMQClient__active.ledger.get(  # type: ignore[attr-defined]
                client._RabbitMQClient__active.purge_key  # type: ignore[attr-defined]
            )

            if purge is not None and purge.task is not None:
                break

        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing

        assert guard.forgotten == []
    finally:
        lock.release()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_deferred_guard_cleanup_waits_for_confirmation_task() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _LateConnection()
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    await _cancel_close(client, connection.started)
    assert guard.forgotten == []

    connection.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert connection.completed is True
    assert _forgotten_once(guard.forgotten)


class _NackTrackingRaw(_CloseRaw):
    def __init__(self, message_id: str) -> None:
        super().__init__(message_id)
        self.nack_calls: list[bool] = []

    async def nack(self, requeue: bool = True) -> None:
        self.nack_calls.append(requeue)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("requeue", "count"),
    [(False, True), (True, False)],
    ids=["terminal", "uncounted"],
)
async def test_plain_nack_honors_terminal_reject_and_acks_requeue_copy(
    requeue: bool,
    count: bool,
) -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    raw = _NackTrackingRaw("a")
    _mark_published(client, raw)

    assert await client.nack("q", ["a"], requeue=requeue, count=count) == 1

    if requeue:
        assert raw.nack_calls == []
        assert raw.acked is True
    else:
        assert raw.nack_calls == [False]
        assert raw.acked is False

    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cancelled_initialize_during_pending_clear_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    connection = _Connection()
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=connection))
    started = asyncio.Event()
    release = asyncio.Event()

    async def blocking_clear(self: RabbitMQClient) -> None:
        del self
        started.set()
        await release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    task = asyncio.create_task(client.initialize("amqp://replacement.example/"))
    await started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    release.set()
    await client.close()

    assert connection.is_closed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]


class _SetupGuard:
    def __init__(self) -> None:
        from forze.application.contracts.transport import TransportPolicy

        self.policy = TransportPolicy()
        self.evidence = object()
        self.forgotten: list[int] = []
        self.admitted = 0

    def policy_for(self, target: str) -> Any:
        del target
        return self.policy

    def admit(self, leg: Any, *, owner: int, context: Any = None) -> None:
        del leg, context
        self.admitted += 1
        del owner

    def forget(self, owner: int) -> None:
        self.forgotten.append(owner)


@pytest.mark.asyncio
async def test_cancelled_initialize_during_pending_clear_keeps_evidence_until_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    connection = _LateConnection()
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=connection))
    clear_started = asyncio.Event()
    clear_release = asyncio.Event()

    async def blocking_clear(self: RabbitMQClient) -> None:
        del self
        clear_started.set()
        await clear_release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    task = asyncio.create_task(
        client.initialize(
            "amqp://replacement.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )
    )
    await clear_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    await asyncio.wait_for(connection.started.wait(), 1)
    assert connection.is_closed is False
    assert guard.forgotten == []

    connection.release.set()
    clear_release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert connection.completed is True
    assert _forgotten_once(guard.forgotten)
    await client.close()


@pytest.mark.asyncio
async def test_cancelled_setup_keeps_same_guard_across_older_and_new_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    old = _LateConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    new = _LateConnection()
    new.started = asyncio.Event()
    new.release = asyncio.Event()
    connections = iter([old, new])
    connect = AsyncMock(side_effect=lambda *a, **k: next(connections))
    monkeypatch.setattr(rmq_module, "connect_robust", connect)
    await client.initialize(
        "amqp://old.example/",
        transport_guard=guard,
        transport_target="forze_rabbitmq:RabbitMQClient",
    )
    old_token = client._RabbitMQClient__generations[0]  # type: ignore[attr-defined]
    closing = asyncio.create_task(client.close())
    await old.started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    clear_started = asyncio.Event()
    clear_release = asyncio.Event()

    async def blocking_clear(self: RabbitMQClient) -> None:
        del self
        clear_started.set()
        await clear_release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    replacement = asyncio.create_task(
        client.initialize(
            "amqp://new.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )
    )
    await clear_started.wait()
    replacement.cancel()
    with pytest.raises(asyncio.CancelledError):
        await replacement

    await asyncio.wait_for(new.started.wait(), 1)
    assert guard.forgotten == []

    old.release.set()
    clear_release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if old_token in guard.forgotten:
            break

    assert old.completed is True
    assert new.is_closed is False
    assert old_token in guard.forgotten
    assert len(guard.forgotten) == 1

    new.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if len(guard.forgotten) == 2:
            break

    assert new.completed is True
    assert len(guard.forgotten) == 2
    assert old_token in guard.forgotten
    await client.close()


@pytest.mark.asyncio
async def test_failed_setup_connection_release_keeps_guard_until_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _FailOnceConnection(asyncio.CancelledError())
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=connection))
    started = asyncio.Event()
    release = asyncio.Event()

    async def blocking_clear(self: RabbitMQClient) -> None:
        del self
        started.set()
        await release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    task = asyncio.create_task(
        client.initialize(
            "amqp://replacement.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    for _ in range(50):
        await asyncio.sleep(0)

        if connection.calls:
            break

    assert connection.calls == 1
    assert connection.is_closed is False
    assert guard.forgotten == []

    release.set()
    await client.close()

    assert connection.calls == 2
    assert connection.is_closed is True
    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_failed_reconnect_before_open_keeps_guard_until_prior_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    old = _LateConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=old))
    await client.initialize(
        "amqp://old.example/",
        transport_guard=guard,
        transport_target="forze_rabbitmq:RabbitMQClient",
    )
    old_token = client._RabbitMQClient__generations[0]  # type: ignore[attr-defined]
    closing = asyncio.create_task(client.close())
    await old.started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=RuntimeError("cannot connect")),
    )

    with pytest.raises(RuntimeError, match="cannot connect"):
        await client.initialize(
            "amqp://new.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )

    # Only the failed replacement's token is forgotten; the predecessor stays live.
    assert _forgotten_once(guard.forgotten) is not old_token
    assert old_token not in guard.forgotten

    old.release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if old_token in guard.forgotten:
            break

    assert old.completed is True
    assert old_token in guard.forgotten
    assert len(guard.forgotten) == 2
    await client.close()


@pytest.mark.asyncio
async def test_failed_reconnect_with_shared_evidence_retires_new_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    replacement = _SetupGuard()
    replacement.evidence = guard.evidence
    old = _LateConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=old))
    await client.initialize(
        "amqp://old.example/",
        transport_guard=guard,
        transport_target="forze_rabbitmq:RabbitMQClient",
    )
    old_token = client._RabbitMQClient__generations[0]  # type: ignore[attr-defined]
    closing = asyncio.create_task(client.close())
    await old.started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=RuntimeError("cannot connect")),
    )

    with pytest.raises(RuntimeError, match="cannot connect"):
        await client.initialize(
            "amqp://new.example/",
            transport_guard=replacement,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )

    assert guard.forgotten == []
    assert _forgotten_once(replacement.forgotten) is not old_token

    old.release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if old_token in guard.forgotten:
            break

    assert _forgotten_once(guard.forgotten) is old_token
    assert len(replacement.forgotten) == 1
    await client.close()


@pytest.mark.asyncio
async def test_failed_setup_without_connection_forgets_same_guard_immediately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=RuntimeError("cannot connect")),
    )

    with pytest.raises(RuntimeError, match="cannot connect"):
        await client.initialize(
            "amqp://replacement.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )

    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_close_keeps_guard_while_setup_release_still_in_flight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    connection = _LateConnection()
    connection.started = asyncio.Event()
    connection.release = asyncio.Event()
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=connection))
    clear_started = asyncio.Event()
    clear_release = asyncio.Event()

    async def blocking_clear(self: RabbitMQClient) -> None:
        del self
        clear_started.set()
        await clear_release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    initializing = asyncio.create_task(
        client.initialize(
            "amqp://replacement.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )
    )
    await clear_started.wait()
    initializing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await initializing
    await asyncio.wait_for(connection.started.wait(), 1)
    assert guard.forgotten == []

    closing = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert guard.forgotten == []

    connection.release.set()
    clear_release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert connection.completed is True
    assert _forgotten_once(guard.forgotten)
    await client.close()


@pytest.mark.asyncio
async def test_ensure_close_preserves_unfinished_previous_release() -> None:
    client = RabbitMQClient()
    old = _LateConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    client._RabbitMQClient__connection = old  # type: ignore[attr-defined]

    closing = asyncio.create_task(client.close())
    await old.started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    replacement = _Connection()
    generation = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    assert generation is not None
    handle = client._RabbitMQClient__register_connection_handle(  # type: ignore[attr-defined]
        generation, replacement
    )
    replacement_close = generation.ledger.attempt(handle)

    assert any(
        handle.resource is old
        for handle in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]
    )
    assert await replacement_close is True

    old.release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if old.completed:
            break

    assert old.completed is True
    await client.close()


@pytest.mark.asyncio
async def test_failed_setup_without_connection_forgets_new_guard_immediately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=RuntimeError("cannot connect")),
    )

    with pytest.raises(RuntimeError, match="cannot connect"):
        await client.initialize(
            "amqp://replacement.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )

    assert _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_failed_initialize_waits_for_prior_cancelled_close_clear_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=_Connection()))
    await client.initialize(
        "amqp://old.example/",
        transport_guard=guard,
        transport_target="forze_rabbitmq:RabbitMQClient",
    )
    old_token = client._RabbitMQClient__generations[0]  # type: ignore[attr-defined]
    clear_started = asyncio.Event()
    clear_release = asyncio.Event()

    async def blocking_clear(self: RabbitMQClient) -> None:
        del self
        clear_started.set()
        await clear_release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    closing = asyncio.create_task(client.close())
    await clear_started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert guard.forgotten == []

    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=RuntimeError("cannot connect")),
    )
    with pytest.raises(RuntimeError, match="cannot connect"):
        await client.initialize(
            "amqp://new.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )

    # Only the failed new generation's token is forgotten immediately.
    assert _forgotten_once(guard.forgotten) is not old_token
    assert old_token not in guard.forgotten

    clear_release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if old_token in guard.forgotten:
            break

    assert old_token in guard.forgotten
    assert len(guard.forgotten) == 2
    await client.close()


@pytest.mark.asyncio
async def test_failed_initialize_keeps_prior_clear_task_and_new_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _SetupGuard()
    old = _Connection()
    replacement = _LateConnection()
    replacement.started = asyncio.Event()
    replacement.release = asyncio.Event()
    connections = iter([old, replacement])
    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=lambda *a, **k: next(connections)),
    )
    await client.initialize(
        "amqp://old.example/",
        transport_guard=guard,
        transport_target="forze_rabbitmq:RabbitMQClient",
    )
    first_clear_started = asyncio.Event()
    first_clear_release = asyncio.Event()
    second_clear_started = asyncio.Event()
    second_clear_release = asyncio.Event()
    clear_calls = 0

    async def blocking_clear(self: RabbitMQClient) -> None:
        nonlocal clear_calls
        del self
        clear_calls += 1

        if clear_calls == 1:
            first_clear_started.set()
            await first_clear_release.wait()
        else:
            second_clear_started.set()
            await second_clear_release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    closing = asyncio.create_task(client.close())
    await first_clear_started.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert guard.forgotten == []

    initializing = asyncio.create_task(
        client.initialize(
            "amqp://new.example/",
            transport_guard=guard,
            transport_target="forze_rabbitmq:RabbitMQClient",
        )
    )
    await second_clear_started.wait()
    initializing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await initializing
    await asyncio.wait_for(replacement.started.wait(), 1)
    assert guard.forgotten == []

    replacement.release.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert replacement.completed is True
    assert guard.forgotten == []

    first_clear_release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert _forgotten_once(guard.forgotten)
    second_clear_release.set()
    await client.close()


# ----------------------- #
# Whole-class teardown probes (P2, P3, P4, P5, P8, P9).


@pytest.mark.asyncio
async def test_p2_rmq_predecessor_handle_survives_replacement_install(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    old = _LateConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    client._RabbitMQClient__connection = old  # type: ignore[attr-defined]

    await _cancel_close(client, old.started)
    assert old.calls == 1
    assert not old.completed

    replacement = _Connection()
    monkeypatch.setattr(rmq_module, "connect_robust", AsyncMock(return_value=replacement))
    await client.initialize("amqp://replacement.example/")

    assert any(
        handle.resource is old
        for handle in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]
    )
    assert old.completed is False

    old.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if old.completed and not any(
            handle.resource is old
            for handle in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]
        ):
            break

    assert old.completed is True
    assert not any(
        handle.resource is old
        for handle in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]
    )
    assert guard.forgotten
    assert all(type(owner).__name__ == "_RMQGeneration" for owner in guard.forgotten)
    await client.close()


@pytest.mark.asyncio
async def test_p3_rmq_predecessor_failure_still_closes_replacement() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    old = _FailOnceConnection(asyncio.CancelledError(), failures=2)
    client._RabbitMQClient__connection = old  # type: ignore[attr-defined]

    await client.close()
    assert old.calls == 1
    assert old.is_closed is False
    assert guard.forgotten == []

    replacement = _Connection()
    client._RabbitMQClient__connection = replacement  # type: ignore[attr-defined]
    await client.close()

    assert old.calls == 2
    assert old.is_closed is False
    assert replacement.calls == 1
    assert replacement.is_closed is True
    assert len(guard.forgotten) == 1
    assert any(
        handle.resource is old
        for handle in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]
    )

    await client.close()
    assert old.calls == 3
    assert old.is_closed is True
    assert client._RabbitMQClient__connection_handles == []  # type: ignore[attr-defined]
    assert len(guard.forgotten) == 2


class _ProbePublishChannel(_PublishChannel):
    def __init__(self, exchange: _PublishExchange) -> None:
        super().__init__(exchange)
        self.closed = False

    async def set_qos(self, prefetch_count: int) -> None:
        del prefetch_count

    async def close(self) -> None:
        self.closed = True


class _BlockingPublishConnection:
    is_closed = False

    def __init__(self, exchange: _PublishExchange) -> None:
        self.exchange = exchange
        self.close_started = asyncio.Event()
        self.nack_started = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = 0
        self.close_calls = 0

    async def channel(self, publisher_confirms: bool = True) -> _ProbePublishChannel:
        del publisher_confirms
        self.calls += 1

        if self.calls == 1:
            self.close_started.set()
        else:
            self.nack_started.set()

        await self.release.wait()
        return _ProbePublishChannel(self.exchange)

    async def close(self) -> None:
        self.close_calls += 1
        self.is_closed = True


class _TrackedReplacementConnection(_Connection):
    def __init__(self) -> None:
        super().__init__()
        self.channel_calls = 0

    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        self.channel_calls += 1
        return _Channel()


@pytest.mark.asyncio
async def test_p4_rmq_snapshot_cannot_publish_after_connection_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    exchange = _PublishExchange()
    old_connection = _BlockingPublishConnection(exchange)
    replacement = _TrackedReplacementConnection()
    connections = iter([old_connection, replacement])
    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=lambda *a, **k: next(connections)),
    )
    await client.initialize("amqp://old.example/")
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    raw = _CloseRaw("old")
    client._RabbitMQClient__pending["old"] = ("q", raw)  # type: ignore[attr-defined]

    closing = asyncio.create_task(client.close())
    await old_connection.close_started.wait()
    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await closing

    assert exchange.published == []

    nacking = asyncio.create_task(client.nack("q", ["old"], requeue=True))
    await old_connection.nack_started.wait()

    await client.initialize("amqp://replacement.example/")
    old_connection.release.set()
    nacked = await nacking

    assert nacked == 0
    assert exchange.published == []
    assert raw.ack_calls == 0
    assert replacement.channel_calls == 0
    assert "old" in client._RabbitMQClient__pending  # type: ignore[attr-defined]

    await client.close()
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert old_connection.close_calls == 1


class _AckHangsThenFails(_CloseRaw):
    def __init__(self, message_id: str) -> None:
        super().__init__(message_id)
        self.ack_started = asyncio.Event()
        self.ack_calls = 0

    async def ack(self) -> None:
        self.ack_calls += 1

        if self.ack_calls == 1:
            self.ack_started.set()
            await asyncio.Event().wait()

        raise RuntimeError("ambiguous ack")


@pytest.mark.asyncio
async def test_p5_rmq_cancelled_publish_never_republishes_when_ack_is_ambiguous() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    raw = _AckHangsThenFails("a")
    client._RabbitMQClient__pending["a"] = ("q", raw)  # type: ignore[attr-defined]
    exchange = _PublishExchange()
    _use_publish_channel(client, exchange)

    closing = asyncio.create_task(client.close())
    await raw.ack_started.wait()
    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await closing

    assert exchange.published == [b"a"]
    assert set(client._RabbitMQClient__pending) == {"a"}  # type: ignore[attr-defined]

    assert await client.nack("q", ["a"], requeue=True) == 1
    assert raw.ack_calls == 2
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert exchange.published == [b"a"]

    await client.close()
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert exchange.published == [b"a"]


class _AckHangsThenSucceeds(_CloseRaw):
    def __init__(self, message_id: str) -> None:
        super().__init__(message_id)
        self.ack_started = asyncio.Event()
        self.ack_calls = 0
        self.nack_calls: list[bool] = []

    async def ack(self) -> None:
        self.ack_calls += 1

        if self.ack_calls == 1:
            self.ack_started.set()
            await asyncio.Event().wait()

        self.acked = True

    async def nack(self, requeue: bool = True) -> None:
        self.nack_calls.append(requeue)


@pytest.mark.asyncio
async def test_p8_rmq_terminal_nack_rejects_published_original_on_broker() -> None:
    client = RabbitMQClient()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    client._RabbitMQClient__declare_queue = AsyncMock()  # type: ignore[attr-defined]
    raw = _AckHangsThenSucceeds("a")
    client._RabbitMQClient__pending["a"] = ("q", raw)  # type: ignore[attr-defined]
    exchange = _PublishExchange()
    _use_publish_channel(client, exchange)

    closing = asyncio.create_task(client.close())
    await raw.ack_started.wait()
    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await closing

    assert await client.nack("q", ["a"], requeue=False) == 1
    assert raw.nack_calls == [False]
    assert raw.ack_calls == 1
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    await client.close()


@pytest.mark.asyncio
async def test_p9_rmq_background_release_purges_old_generation_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = RabbitMQClient()
    old = _LateConnection()
    old.started = asyncio.Event()
    old.release = asyncio.Event()
    replacement = _Connection()
    connections = iter([old, replacement])
    monkeypatch.setattr(
        rmq_module,
        "connect_robust",
        AsyncMock(side_effect=lambda *a, **k: next(connections)),
    )
    await client.initialize("amqp://old.example/")

    closing = asyncio.create_task(client.close())
    await old.started.wait()
    old_message = _PendingMessage("old")
    client._RabbitMQClient__pending["old"] = ("q", old_message)  # type: ignore[attr-defined]
    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await closing

    await client.initialize("amqp://new.example/")
    assert "old" in client._RabbitMQClient__pending  # type: ignore[attr-defined]

    new_message = _PendingMessage("new")
    client._RabbitMQClient__pending["new"] = ("q", new_message)  # type: ignore[attr-defined]
    old.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if "old" not in client._RabbitMQClient__pending:  # type: ignore[attr-defined]
            break

    assert set(client._RabbitMQClient__pending) == {"new"}  # type: ignore[attr-defined]
    assert old_message.nack_calls == []
    await client.close()
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
