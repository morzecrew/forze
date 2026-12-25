"""Cancellation during Kafka close must not lose resources it has not released."""

import asyncio

import pytest

pytest.importorskip("aiokafka")

from forze_kafka.kernel.client import KafkaClient

# ----------------------- #


class _StopRecorder:
    def __init__(self, *, hang_first: bool = False) -> None:
        self.calls = 0
        self.hang_first = hang_first
        self.started = asyncio.Event()

    async def stop(self) -> None:
        self.calls += 1
        if self.hang_first and self.calls == 1:
            self.started.set()
            await asyncio.Event().wait()

    async def close(self) -> None:
        self.calls += 1
        if self.hang_first and self.calls == 1:
            self.started.set()
            await asyncio.Event().wait()


class _Consumer(_StopRecorder):
    async def stop(self) -> None:
        await super().stop()


class _Producer(_StopRecorder):
    pass


class _Admin(_StopRecorder):
    async def close(self) -> None:
        self.calls += 1
        if self.hang_first and self.calls == 1:
            self.started.set()
            await asyncio.Event().wait()


class _Guard:
    def __init__(self) -> None:
        self.forgotten: list[int] = []

    def forget(self, owner: int) -> None:
        self.forgotten.append(owner)


class _CancelOnSecondLock:
    """Lock that cancels the second acquisition, after the teardown snapshot."""

    def __init__(self) -> None:
        self.entries = 0
        self._lock = asyncio.Lock()

    async def __aenter__(self) -> None:
        self.entries += 1
        if self.entries == 2:
            raise asyncio.CancelledError
        await self._lock.acquire()

    async def __aexit__(self, *args: object) -> None:
        self._lock.release()


def _client(
    *,
    consumers: dict[tuple[str, str, tuple[str, ...]], _Consumer] | None = None,
    producer: _Producer | None = None,
    admin: _Admin | None = None,
    guard: _Guard | None = None,
) -> tuple[KafkaClient, _Guard]:
    client = KafkaClient()
    guard = guard or _Guard()
    client._KafkaClient__guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__consumer_guard = guard  # type: ignore[attr-defined]

    if consumers is not None:
        client._KafkaClient__consumers = consumers  # type: ignore[attr-defined]
    if producer is not None:
        client._KafkaClient__producer = producer  # type: ignore[attr-defined]
    if admin is not None:
        client._KafkaClient__admin = admin  # type: ignore[attr-defined]

    return client, guard


async def _cancel_close(client: KafkaClient, started: asyncio.Event) -> None:
    task = asyncio.create_task(client.close())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# ----------------------- #


@pytest.mark.asyncio
async def test_cancelled_consumer_stop_keeps_remaining_consumers_for_second_close() -> None:
    slow = _Consumer(hang_first=True)
    other = _Consumer()
    producer = _Producer()
    admin = _Admin()
    client, guard = _client(
        consumers={("g", "a", ("t",)): slow, ("g", "b", ("t",)): other},
        producer=producer,
        admin=admin,
    )

    await _cancel_close(client, slow.started)

    # The first close stopped short: the map still holds what it did not release.
    assert client._KafkaClient__consumers  # type: ignore[attr-defined]
    assert guard.forgotten == []

    await client.close()

    assert slow.calls == 2
    assert other.calls == 1
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]
    assert producer.calls == 1
    assert admin.calls == 1
    assert guard.forgotten == [id(client)]


@pytest.mark.asyncio
async def test_cancelled_producer_stop_keeps_producer_for_second_close() -> None:
    consumer = _Consumer()
    producer = _Producer(hang_first=True)
    admin = _Admin()
    client, guard = _client(
        consumers={("g", "a", ("t",)): consumer},
        producer=producer,
        admin=admin,
    )

    await _cancel_close(client, producer.started)

    assert client._KafkaClient__producer is producer  # type: ignore[attr-defined]
    assert guard.forgotten == []

    await client.close()

    assert producer.calls == 2
    assert client._KafkaClient__producer is None  # type: ignore[attr-defined]
    assert guard.forgotten == [id(client)]


@pytest.mark.asyncio
async def test_cancelled_admin_close_keeps_admin_for_second_close() -> None:
    consumer = _Consumer()
    producer = _Producer()
    admin = _Admin(hang_first=True)
    client, guard = _client(
        consumers={("g", "a", ("t",)): consumer},
        producer=producer,
        admin=admin,
    )

    await _cancel_close(client, admin.started)

    assert client._KafkaClient__admin is admin  # type: ignore[attr-defined]
    assert guard.forgotten == []

    await client.close()

    assert admin.calls == 2
    assert producer.calls == 1
    assert consumer.calls == 1
    assert client._KafkaClient__admin is None  # type: ignore[attr-defined]
    assert guard.forgotten == [id(client)]


@pytest.mark.asyncio
async def test_cancelled_consumer_removal_keeps_entry_and_guard() -> None:
    consumer = _Consumer()
    producer = _Producer()
    admin = _Admin()
    client, guard = _client(
        consumers={("g", "a", ("t",)): consumer},
        producer=producer,
        admin=admin,
    )
    client._KafkaClient__consumer_lock = _CancelOnSecondLock()  # type: ignore[attr-defined]

    with pytest.raises(asyncio.CancelledError):
        await client.close()

    assert consumer.calls == 1
    assert set(client._KafkaClient__consumers) == {("g", "a", ("t",))}  # type: ignore[attr-defined]
    assert producer.calls == 0
    assert admin.calls == 0
    assert guard.forgotten == []

    await client.close()

    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]
    assert producer.calls == 1
    assert admin.calls == 1
    assert guard.forgotten == [id(client)]


@pytest.mark.asyncio
async def test_consumer_replaced_during_stop_is_not_deleted() -> None:
    replacement = _Consumer()
    client, _ = _client()

    class _ReplacingConsumer(_Consumer):
        async def stop(self) -> None:
            await super().stop()
            client._KafkaClient__consumers[key] = replacement  # type: ignore[attr-defined]

    key = ("g", "a", ("t",))
    original = _ReplacingConsumer()
    client._KafkaClient__consumers = {key: original}  # type: ignore[attr-defined]

    await client.close()

    assert client._KafkaClient__consumers == {key: replacement}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_discard_consumer_keeps_entry_when_cancelled_during_stop() -> None:
    consumer = _Consumer(hang_first=True)
    key = ("g", "a", ("t",))
    client, _ = _client(consumers={key: consumer})

    task = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await consumer.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert client._KafkaClient__consumers == {key: consumer}  # type: ignore[attr-defined]

    await client.discard_consumer(consumer)  # type: ignore[arg-type]

    assert consumer.calls == 2
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]

    # Idempotent: discarding a consumer that is no longer pooled is a no-op.
    await client.discard_consumer(consumer)  # type: ignore[arg-type]
