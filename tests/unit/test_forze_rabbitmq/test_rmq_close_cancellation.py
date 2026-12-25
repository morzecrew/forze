"""Cancellation during RabbitMQ close must not lose pending deliveries or the connection."""

from typing import Any

import pytest

pytest.importorskip("aio_pika")

from forze_rabbitmq.kernel.client import RabbitMQClient, RabbitMQConfig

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
            import asyncio

            await asyncio.Event().wait()


class _Channel:
    is_closed = False

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _Connection:
    is_closed = False

    def __init__(self, *, hang_first: bool = False) -> None:
        self.hang_first = hang_first
        self.calls = 0
        self.started = None

    async def close(self) -> None:
        self.calls += 1
        if self.hang_first and self.calls == 1:
            assert self.started is not None
            self.started.set()
            import asyncio

            await asyncio.Event().wait()
        self.is_closed = True


def _client_with_pending(messages: list[_PendingMessage]) -> RabbitMQClient:
    client = RabbitMQClient()
    client._RabbitMQClient__pending_channel = _Channel()  # type: ignore[attr-defined]
    pending = client._RabbitMQClient__pending  # type: ignore[attr-defined]
    for message in messages:
        pending[message.message_id] = ("q", message)
    return client


async def _cancel_close(client: RabbitMQClient, started: Any) -> None:
    import asyncio

    task = asyncio.create_task(client.close())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# ----------------------- #


@pytest.mark.asyncio
async def test_cancelled_nack_keeps_pending_deliveries_for_second_close() -> None:
    import asyncio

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
    import asyncio

    client = _client_with_pending([_PendingMessage("a"), _PendingMessage("b")])
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]

    started = asyncio.Event()
    calls = 0

    async def requeue(queue: str, raws: list[Any]) -> list[bool]:
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            await asyncio.Event().wait()
        return [True for _ in raws]

    client._RabbitMQClient__requeue_counted = requeue  # type: ignore[attr-defined]

    await _cancel_close(client, started)

    assert set(client._RabbitMQClient__pending) == {"a", "b"}  # type: ignore[attr-defined]

    await client.close()

    assert calls == 2
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cancelled_connection_close_keeps_connection_for_second_close() -> None:
    import asyncio

    client = RabbitMQClient()
    connection = _Connection(hang_first=True)
    connection.started = asyncio.Event()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]

    await _cancel_close(client, connection.started)

    assert client._RabbitMQClient__connection is connection  # type: ignore[attr-defined]

    await client.close()

    assert connection.calls == 2
    assert connection.is_closed is True
    assert client._RabbitMQClient__connection is None  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cancelled_connection_close_keeps_delivery_registered_during_await() -> None:
    import asyncio

    client = RabbitMQClient()
    connection = _Connection(hang_first=True)
    connection.started = asyncio.Event()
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

    await client.close()

    assert late.nack_calls == [True]
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
