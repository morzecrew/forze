"""Full-lifecycle retention probes for the RabbitMQ client (P12–P17, P19)."""

import asyncio
from typing import Any

import pytest

from forze.base.exceptions import CoreException
from forze_rabbitmq.kernel.client import RabbitMQClient, RabbitMQConfig
from forze_rabbitmq.kernel.client import client as rmq_module

pytest.importorskip("aio_pika")


class _Guard:
    def __init__(self) -> None:
        self.forgotten: list[Any] = []

    def forget(self, owner: Any) -> None:
        self.forgotten.append(owner)


class _Raw:
    def __init__(
        self,
        message_id: str,
        *,
        ack_error: BaseException | None = None,
        nack_error: BaseException | None = None,
    ) -> None:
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
        self.nack_calls: list[bool] = []
        self.ack_error = ack_error
        self.nack_error = nack_error

    async def ack(self) -> None:
        self.ack_calls += 1
        if self.ack_error is not None:
            raise self.ack_error

    async def nack(self, requeue: bool = True) -> None:
        self.nack_calls.append(requeue)
        if self.nack_error is not None:
            raise self.nack_error


class _Exchange:
    def __init__(self) -> None:
        self.published: list[bytes] = []

    async def publish(self, message: Any, routing_key: str) -> None:
        del routing_key
        self.published.append(message.body)


class _Channel:
    def __init__(
        self,
        *,
        closed: bool = False,
        block_qos: bool = False,
        qos_error: BaseException | None = None,
        close_error: BaseException | None = None,
        close_failures: int = 0,
        block_close: bool = False,
    ) -> None:
        self.is_closed = closed
        self.close_calls = 0
        self.close_error = close_error
        self.close_failures = close_failures
        self.qos_error = qos_error
        self.qos = None
        self.set_qos_entered = asyncio.Event()
        self.set_qos_release = asyncio.Event()
        self.block_qos = block_qos
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.block_close = block_close
        self.default_exchange = _Exchange()
        self.declared: list[str] = []

    async def set_qos(self, prefetch_count: int) -> None:
        self.qos = prefetch_count
        if self.block_qos:
            self.set_qos_entered.set()
            await self.set_qos_release.wait()
        if self.qos_error is not None:
            raise self.qos_error

    async def close(self) -> None:
        self.close_calls += 1
        if self.close_started is not None:
            self.close_started.set()
        if self.close_failures > 0:
            self.close_failures -= 1
            if self.close_error is not None:
                raise self.close_error
        if self.block_close:
            await self.close_release.wait()
        self.is_closed = True

    async def declare_queue(self, queue: str, **kwargs: object) -> Any:
        del kwargs
        self.declared.append(queue)
        return _Queue(queue)


class _Queue:
    def __init__(self, queue: str) -> None:
        self.queue = queue


class _Connection:
    def __init__(
        self,
        channels: list[_Channel] | None = None,
        *,
        channel_block: bool = False,
        close_error: BaseException | None = None,
    ) -> None:
        self.is_closed = False
        self.close_calls = 0
        self.channels = list(channels or [])
        self.channel_block = channel_block
        self.channel_entered = asyncio.Event()
        self.channel_release = asyncio.Event()
        self.close_error = close_error
        self.returned: list[_Channel] = []

    async def close(self) -> None:
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error
        self.is_closed = True

    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        if self.channel_block:
            self.channel_entered.set()
            await self.channel_release.wait()
        channel = self.channels.pop(0)
        self.returned.append(channel)
        return channel


def _seed(
    *,
    connection: _Connection | None = None,
    pending_channel: _Channel | None = None,
) -> tuple[RabbitMQClient, _Guard, Any]:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    if connection is not None:
        client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]
    if pending_channel is not None:
        client._RabbitMQClient__pending_channel = pending_channel  # type: ignore[attr-defined]
    generation = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    assert generation is not None
    return client, guard, generation


def _add_delivery(client: RabbitMQClient, generation: Any, raw: _Raw) -> Any:
    entry = rmq_module._PendingDelivery(
        queue="q",
        raw=raw,
        connection_generation=generation,
        pending_generation=generation.pending_generation,
    )
    client._RabbitMQClient__pending[raw.message_id] = entry  # type: ignore[attr-defined]
    return entry


def _patch_clear_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[int], list[bool]]:
    original = RabbitMQClient._RabbitMQClient__clear_pending  # type: ignore[attr-defined]
    calls: list[int] = []
    fail_first = [True]

    async def clear(self: RabbitMQClient) -> None:
        calls.append(1)
        if fail_first[0]:
            raise RuntimeError("purge failed")
        await original(self)

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", clear)
    return calls, fail_first


@pytest.mark.asyncio
async def test_p12_failed_purge_retains_retry_trigger_across_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, guard, generation = _seed(pending_channel=_Channel())
    raw = _Raw("a", nack_error=RuntimeError("nack failed"))
    _add_delivery(client, generation, raw)
    calls, fail = _patch_clear_pending(monkeypatch)

    await client.close()
    assert "a" in client._RabbitMQClient__pending  # type: ignore[attr-defined]
    assert guard.forgotten == []
    assert len(calls) == 1

    await client.close()
    await client.close()
    assert "a" in client._RabbitMQClient__pending  # type: ignore[attr-defined]
    assert guard.forgotten == []
    assert len(calls) == 3

    fail[0] = False
    await client.close()
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert guard.forgotten == [generation]
    assert len(calls) == 4


@pytest.mark.asyncio
async def test_p13_entries_without_channel_or_connection_are_purged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, guard, generation = _seed()
    raw = _Raw("a", nack_error=RuntimeError("nack failed"))
    _add_delivery(client, generation, raw)
    calls, fail = _patch_clear_pending(monkeypatch)

    await client.close()
    assert "a" in client._RabbitMQClient__pending  # type: ignore[attr-defined]
    assert guard.forgotten == []
    assert len(calls) == 1

    fail[0] = False
    await client.close()
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert guard.forgotten == [generation]
    assert len(calls) == 2

    await client.close()
    assert len(calls) == 2
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p14_open_channel_cancel_at_qos_retains_and_closes() -> None:
    channel = _Channel(block_qos=True)
    connection = _Connection([channel])
    client, guard, generation = _seed(connection=connection)

    opening = asyncio.create_task(client.channel().__aenter__())
    await asyncio.wait_for(channel.set_qos_entered.wait(), timeout=0.5)
    opening.cancel()
    with pytest.raises(asyncio.CancelledError):
        await opening

    await client.close()
    assert channel.is_closed is True
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p14_open_channel_qos_error_retains_and_closes() -> None:
    channel = _Channel(qos_error=RuntimeError("qos failed"))
    connection = _Connection([channel])
    client, guard, generation = _seed(connection=connection)

    with pytest.raises(CoreException):
        await client.channel().__aenter__()

    await client.close()
    assert channel.is_closed is True
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p14_channel_closer_failure_retries_on_second_close() -> None:
    channel = _Channel(
        close_error=RuntimeError("close failed"),
        close_failures=1,
    )
    connection = _Connection([channel])
    client, guard, generation = _seed(connection=connection)

    with pytest.raises(CoreException):
        async with client.channel():
            pass

    assert channel.is_closed is False
    assert guard.forgotten == []

    await client.close()
    assert channel.close_calls == 2
    assert channel.is_closed is True
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p15_require_pending_channel_cancel_at_qos_is_closed_and_entries_drain() -> None:
    new_channel = _Channel(block_qos=True)
    connection = _Connection([new_channel])
    old_channel = _Channel(closed=True)
    client, guard, generation = _seed(
        connection=connection,
        pending_channel=old_channel,
    )
    raw = _Raw("old", nack_error=RuntimeError("nack failed"))
    _add_delivery(client, generation, raw)

    reopening = asyncio.create_task(
        client._RabbitMQClient__require_pending_channel()  # type: ignore[attr-defined]
    )
    await asyncio.wait_for(new_channel.set_qos_entered.wait(), timeout=0.5)
    reopening.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reopening

    await client.close()
    assert new_channel.is_closed is True
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p15_require_pending_channel_cancel_at_reopen_purge_is_closed_and_entries_drain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    new_channel = _Channel()
    connection = _Connection([new_channel])
    old_channel = _Channel(closed=True)
    client, guard, generation = _seed(
        connection=connection,
        pending_channel=old_channel,
    )
    raw = _Raw("old", nack_error=RuntimeError("nack failed"))
    _add_delivery(client, generation, raw)
    started = asyncio.Event()

    async def blocking_purge(self: RabbitMQClient, generation: Any) -> None:
        del self, generation
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(
        RabbitMQClient,
        "_RabbitMQClient__purge_pending_on_reopen",
        blocking_purge,
    )
    reopening = asyncio.create_task(
        client._RabbitMQClient__require_pending_channel()  # type: ignore[attr-defined]
    )
    await asyncio.wait_for(started.wait(), timeout=0.5)
    reopening.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reopening

    assert "old" in client._RabbitMQClient__pending  # type: ignore[attr-defined]
    await client.close()
    assert new_channel.is_closed is True
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p16_health_cancel_during_channel_close_retains_and_closes() -> None:
    channel = _Channel(block_close=True)
    connection = _Connection([channel])
    client, guard, generation = _seed(connection=connection)

    health = asyncio.create_task(client.health())
    await asyncio.wait_for(channel.close_started.wait(), timeout=0.5)
    health.cancel()
    with pytest.raises(asyncio.CancelledError):
        await health

    assert channel.is_closed is False
    assert guard.forgotten == []
    channel.close_release.set()
    await client.close()
    assert channel.is_closed is True
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p16_health_channel_close_failure_retries_on_close() -> None:
    channel = _Channel(
        close_error=RuntimeError("health close failed"),
        close_failures=1,
    )
    connection = _Connection([channel])
    client, guard, generation = _seed(connection=connection)

    _, healthy = await client.health()
    assert healthy is False
    assert channel.is_closed is False
    assert guard.forgotten == []

    await client.close()
    assert channel.close_calls == 2
    assert channel.is_closed is True
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p17_counted_requeue_channel_close_failure_retains_and_retries() -> None:
    channel = _Channel(
        close_error=RuntimeError("temp channel close failed"),
        close_failures=1,
    )
    connection = _Connection([channel])
    client, guard, generation = _seed(connection=connection)
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    raw = _Raw("a")
    _add_delivery(client, generation, raw)

    with pytest.raises(CoreException):
        await client.nack("q", ["a"], requeue=True)

    assert "a" in client._RabbitMQClient__pending  # type: ignore[attr-defined]
    assert channel.close_calls == 1
    assert channel.is_closed is False
    assert guard.forgotten == []

    await client.close()
    assert channel.close_calls == 2
    assert channel.is_closed is True
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p19_field_only_connection_is_adopted_and_closed() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    connection = _Connection()
    generation = rmq_module._RMQGeneration(
        guard=guard,
        state="closing",
        connection=connection,
        seeded=True,
    )
    generation.bind(guard)
    client._RabbitMQClient__generations = [generation]  # type: ignore[attr-defined]
    client._RabbitMQClient__active = generation  # type: ignore[attr-defined]

    await client.close()
    assert connection.close_calls == 1
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_p19_field_only_pending_channel_is_adopted_and_closed() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    channel = _Channel()
    generation = rmq_module._RMQGeneration(
        guard=guard,
        state="closing",
        pending_channel=channel,
        seeded=True,
    )
    generation.bind(guard)
    client._RabbitMQClient__generations = [generation]  # type: ignore[attr-defined]
    client._RabbitMQClient__active = generation  # type: ignore[attr-defined]

    await client.close()
    assert channel.close_calls == 1
    assert channel.is_closed is True
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_closed_and_foreign_generation_tracking_is_rejected() -> None:
    client, _, generation = _seed(connection=_Connection())

    async def release() -> bool:
        return True

    closed = rmq_module._RMQGeneration(guard=_Guard(), state="closed")
    with pytest.raises(RuntimeError):
        client._RabbitMQClient__track_generation_handle(  # type: ignore[attr-defined]
            closed, object(), "connection", release, "closed"
        )

    foreign = rmq_module._RMQGeneration(guard=_Guard(), state="ready")
    with pytest.raises(RuntimeError):
        client._RabbitMQClient__track_generation_handle(  # type: ignore[attr-defined]
            foreign, object(), "connection", release, "foreign"
        )

    first = client._RabbitMQClient__register_connection_handle(  # type: ignore[attr-defined]
        generation,
        client._RabbitMQClient__connection,  # type: ignore[attr-defined]
    )
    second = client._RabbitMQClient__register_connection_handle(  # type: ignore[attr-defined]
        generation,
        client._RabbitMQClient__connection,  # type: ignore[attr-defined]
    )
    assert second is first


@pytest.mark.asyncio
async def test_connection_close_confirms_dependent_closed_channel() -> None:
    channel = _Channel(closed=True)
    connection = _Connection()
    client, guard, generation = _seed(connection=connection, pending_channel=channel)

    await client.close()

    assert connection.close_calls == 1
    assert channel.close_calls == 0
    assert generation.pending_channel is None
    assert guard.forgotten == [generation]


@pytest.mark.asyncio
async def test_release_purge_rejected_while_connection_live() -> None:
    client, _, generation = _seed(connection=_Connection())
    handle = client._RabbitMQClient__ensure_purge_handle(generation)  # type: ignore[attr-defined]

    assert await generation.ledger.attempt(handle) is False
    assert generation.ledger.get(generation.purge_key) is handle
    assert handle.confirmed is False


@pytest.mark.asyncio
async def test_eligible_accepts_non_generation_purge_token() -> None:
    client, _, _ = _seed(connection=_Connection())

    async def release() -> bool:
        return True

    handle = rmq_module.RetainedHandle(
        kind="pending-purge",
        resource=object(),
        release=release,
        token=object(),
    )
    assert client._RabbitMQClient__eligible(handle) is True  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_background_failure_marks_generation_failed() -> None:
    client, _, generation = _seed(connection=_Connection())

    async def release() -> bool:
        return True

    foreign = rmq_module.RetainedHandle(
        kind="connection",
        resource=object(),
        release=release,
        token=object(),
    )
    client._RabbitMQClient__background_failure(foreign)  # type: ignore[attr-defined]

    generation.state = "closing"
    failing = generation.ledger.track(object(), "connection", _failed_release)
    await client._RabbitMQClient__background_drain()  # type: ignore[attr-defined]
    assert generation.state == "failed"
    assert generation.ledger.get(failing.resource) is failing


async def _failed_release() -> bool:
    return False


@pytest.mark.asyncio
async def test_close_channel_untracked_fallback() -> None:
    client, _, _ = _seed(connection=_Connection())
    open_channel = _Channel()
    closed_channel = _Channel(closed=True)

    await client._RabbitMQClient__close_channel(open_channel)  # type: ignore[attr-defined]
    await client._RabbitMQClient__close_channel(closed_channel)  # type: ignore[attr-defined]

    assert open_channel.close_calls == 1
    assert closed_channel.close_calls == 0


@pytest.mark.asyncio
async def test_require_pending_channel_branches_without_handle_or_qos() -> None:
    new_channel = _Channel()
    connection = _Connection([new_channel])
    client, guard, generation = _seed(connection=connection)
    client._RabbitMQClient__config = RabbitMQConfig(prefetch_count=0)  # type: ignore[attr-defined]
    generation.pending_channel = _Channel(closed=True)

    channel, _ = await client._RabbitMQClient__require_pending_channel()  # type: ignore[attr-defined]
    assert channel is new_channel
    assert generation.ledger.get(generation.pending_channel) is not None

    await client.close()
    assert guard.forgotten == [generation]

    late_channel = _Channel()
    blocking_connection = _Connection([late_channel], channel_block=True)
    client2, guard2, generation2 = _seed(connection=blocking_connection)
    client2._RabbitMQClient__config = RabbitMQConfig(prefetch_count=0)  # type: ignore[attr-defined]
    generation2.pending_channel = _Channel(closed=True)
    client2._RabbitMQClient__pending_channel = generation2.pending_channel  # type: ignore[attr-defined]
    reopening = asyncio.create_task(
        client2._RabbitMQClient__require_pending_channel()  # type: ignore[attr-defined]
    )
    await asyncio.wait_for(blocking_connection.channel_entered.wait(), timeout=0.5)
    generation2.state = "closing"
    blocking_connection.channel_release.set()
    with pytest.raises(CoreException):
        await reopening
    await client2.close()
    assert guard2.forgotten == [generation2]


@pytest.mark.asyncio
async def test_counted_requeue_cancel_and_closed_owner() -> None:
    blocking = _Channel(block_qos=True)
    connection = _Connection([blocking, _Channel(closed=True)])
    client, _, generation = _seed(connection=connection)
    client._RabbitMQClient__config = RabbitMQConfig(  # type: ignore[attr-defined]
        redelivery_counting=True,
        prefetch_count=1,
    )

    task = asyncio.create_task(
        client._RabbitMQClient__requeue_counted(  # type: ignore[attr-defined]
            "q", [], connection=connection, owner=generation
        )
    )
    await asyncio.wait_for(blocking.set_qos_entered.wait(), timeout=0.5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    blocking.set_qos_release.set()
    await asyncio.sleep(0)

    closed_owner = rmq_module._RMQGeneration(guard=_Guard(), state="closed")
    fallback = _Channel(closed=True)
    fallback_connection = _Connection([fallback])
    client._RabbitMQClient__config = RabbitMQConfig(prefetch_count=0)  # type: ignore[attr-defined]
    outcomes = await client._RabbitMQClient__requeue_counted(  # type: ignore[attr-defined]
        "q", [], connection=fallback_connection, owner=closed_owner
    )
    assert outcomes == []
    assert fallback.close_calls == 0


@pytest.mark.asyncio
async def test_teardown_pending_lock_cancellation_keeps_generation() -> None:
    client, guard, generation = _seed(connection=_Connection())
    await client._RabbitMQClient__pending_lock.acquire()  # type: ignore[attr-defined]

    closing = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    client._RabbitMQClient__pending_lock.release()  # type: ignore[attr-defined]
    assert guard.forgotten == []
    assert generation in client._RabbitMQClient__generations  # type: ignore[attr-defined]
    await client.close()
    assert guard.forgotten == [generation]
