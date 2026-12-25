"""Full-lifecycle retention probes for the Kafka client (P10, P11, P18)."""

import asyncio
from typing import Any

import pytest

from forze.base.exceptions import CoreException
from forze_kafka.kernel.client import KafkaClient
from forze_kafka.kernel.client import client as kafka_module

pytest.importorskip("aiokafka")


def _live_handles(client: KafkaClient) -> dict[int, Any]:
    return {
        id(handle.resource): handle
        for generation in client._KafkaClient__generations  # type: ignore[attr-defined]
        for handle in generation.ledger.live()
    }


class _Guard:
    def __init__(self, events: list[tuple[str, Any]] | None = None) -> None:
        self.forgotten: list[Any] = []
        self.events = events if events is not None else []

    def forget(self, owner: Any) -> None:
        self.forgotten.append(owner)
        self.events.append(("forget", owner))


class _StopRecorder:
    def __init__(
        self,
        *,
        events: list[tuple[str, Any]] | None = None,
        name: str = "resource",
        hang_first: bool = False,
    ) -> None:
        self.calls = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.hang_first = hang_first
        self.events = events
        self.name = name
        self._closed = False

    async def start(self) -> None:
        return None

    def subscribe(self, **kwargs: Any) -> None:
        del kwargs

    async def stop(self) -> None:
        self.calls += 1
        if self.events is not None:
            self.events.append((f"stop:{self.name}", self))
        if self.hang_first and self.calls == 1:
            self.started.set()
            await self.release.wait()
        self._closed = True

    async def close(self) -> None:
        await self.stop()


class _Producer(_StopRecorder):
    pass


class _Admin(_StopRecorder):
    pass


class _StartFailsConsumer(_StopRecorder):
    def __init__(self, events: list[tuple[str, Any]] | None = None) -> None:
        super().__init__(events=events, name="consumer")
        self.start_error: BaseException = RuntimeError("start failed")

    async def start(self) -> None:
        raise self.start_error


class _BlockingStartConsumer(_StopRecorder):
    def __init__(self, events: list[tuple[str, Any]] | None = None) -> None:
        super().__init__(events=events, name="consumer")
        self.start_entered = asyncio.Event()
        self.start_release = asyncio.Event()

    async def start(self) -> None:
        self.start_entered.set()
        await self.start_release.wait()


class _PooledConsumer(_StopRecorder):
    def __init__(self, events: list[tuple[str, Any]] | None = None) -> None:
        super().__init__(events=events, name="consumer")

    def subscribe(self, **kwargs: Any) -> None:
        del kwargs


class _GateSecondLock:
    """Let the first acquisition through, block the second until cancelled."""

    def __init__(self) -> None:
        self.entries = 0
        self.second_entered = asyncio.Event()
        self._lock = asyncio.Lock()

    async def __aenter__(self) -> None:
        self.entries += 1
        if self.entries == 2:
            self.second_entered.set()
            await asyncio.Event().wait()
        await self._lock.acquire()

    async def __aexit__(self, *args: object) -> None:
        self._lock.release()


def _seeded_client(
    *,
    consumer_factory: Any = None,
    events: list[tuple[str, Any]] | None = None,
) -> tuple[KafkaClient, _Guard, _Producer, _Admin]:
    guard = _Guard(events)
    producer = _Producer(events=events, name="producer")
    admin = _Admin(events=events, name="admin")
    client = KafkaClient()
    client._KafkaClient__guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__consumer_guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__producer = producer  # type: ignore[attr-defined]
    client._KafkaClient__admin = admin  # type: ignore[attr-defined]
    if consumer_factory is not None:
        kafka_module.AIOKafkaConsumer = consumer_factory  # type: ignore[assignment]
    return client, guard, producer, admin


def _assert_stopped_before_forget(consumer: _StopRecorder, guard: _Guard) -> None:
    stop_index = next(i for i, (kind, _) in enumerate(guard.events) if kind == "stop:consumer")
    forget_index = next(i for i, (kind, _) in enumerate(guard.events) if kind == "forget")
    assert stop_index < forget_index
    assert len(guard.forgotten) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("transient", [False, True], ids=["pooled", "transient"])
async def test_p10_consumer_start_failure_is_retained_and_stopped(
    transient: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, Any]] = []
    consumer = _StartFailsConsumer(events)
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    client, guard, _, _ = _seeded_client(events=events)
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]

    with pytest.raises(CoreException):
        if transient:
            await client.new_transient_consumer(group="g")
        else:
            await client.get_consumer(group="g", member="m", topics=["t"])

    await client.close()

    assert consumer.calls == 1
    assert consumer._closed is True
    _assert_stopped_before_forget(consumer, guard)
    assert client._KafkaClient__generations == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
@pytest.mark.parametrize("transient", [False, True], ids=["pooled", "transient"])
async def test_p10_consumer_cancelled_mid_start_is_stopped_on_close(
    transient: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, Any]] = []
    consumer = _BlockingStartConsumer(events)
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    client, guard, _, _ = _seeded_client(events=events)
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]

    task = asyncio.create_task(
        client.new_transient_consumer(group="g")
        if transient
        else client.get_consumer(group="g", member="m", topics=["t"])
    )
    await consumer.start_entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    await client.close()

    assert consumer.calls == 1
    _assert_stopped_before_forget(consumer, guard)
    assert client._KafkaClient__generations == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_p11_consumer_cancelled_after_start_before_pool_insert_is_stopped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, Any]] = []
    consumer = _PooledConsumer(events)
    consumer.start = lambda: asyncio.sleep(0)  # type: ignore[method-assign]
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    client, guard, _, _ = _seeded_client(events=events)
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    gate = _GateSecondLock()
    client._KafkaClient__consumer_lock = gate  # type: ignore[attr-defined]

    task = asyncio.create_task(client.get_consumer(group="g", member="m", topics=["t"]))
    await gate.second_entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]
    await client.close()

    assert consumer.calls == 1
    assert consumer._closed is True
    _assert_stopped_before_forget(consumer, guard)
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_p11_consumer_release_cancelled_during_close_is_awaited_by_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, Any]] = []
    consumer = _PooledConsumer(events)
    consumer.start = lambda: asyncio.sleep(0)  # type: ignore[method-assign]
    consumer.hang_first = True
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    client, guard, _, _ = _seeded_client(events=events)
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    gate = _GateSecondLock()
    client._KafkaClient__consumer_lock = gate  # type: ignore[attr-defined]

    task = asyncio.create_task(client.get_consumer(group="g", member="m", topics=["t"]))
    await gate.second_entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    closing = asyncio.create_task(client.close())
    await asyncio.wait_for(consumer.started.wait(), timeout=0.5)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert guard.forgotten == []

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not retry.done()
    consumer.release.set()
    await retry

    assert consumer.calls == 1
    _assert_stopped_before_forget(consumer, guard)


@pytest.mark.asyncio
async def test_p18_discard_consumer_from_released_generation_is_noop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, Any]] = []
    old_consumer = _PooledConsumer(events)
    old_consumer.start = lambda: asyncio.sleep(0)  # type: ignore[method-assign]
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: old_consumer)
    client, guard, _, _ = _seeded_client(events=events)
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    assert await client.get_consumer(group="g", member="m", topics=["t"]) is old_consumer

    await client.close()
    assert old_consumer.calls == 1

    replacement_producer = _Producer(events=events, name="producer2")
    replacement_admin = _Admin(events=events, name="admin2")
    client._KafkaClient__producer = replacement_producer  # type: ignore[attr-defined]
    client._KafkaClient__admin = replacement_admin  # type: ignore[attr-defined]
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    new_generation = client._KafkaClient__active  # type: ignore[attr-defined]
    assert new_generation is not None

    await client.discard_consumer(old_consumer)  # type: ignore[arg-type]

    assert old_consumer.calls == 1
    assert _live_handles(client) == {}

    await client.close()
    assert len(guard.forgotten) == 2


@pytest.mark.asyncio
async def test_p18_discard_after_cancelled_close_release_does_not_restop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, Any]] = []
    consumer = _PooledConsumer(events)
    consumer.start = lambda: asyncio.sleep(0)  # type: ignore[method-assign]
    consumer.hang_first = True
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    client, guard, _, _ = _seeded_client(events=events)
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    assert await client.get_consumer(group="g", member="m", topics=["t"]) is consumer

    closing = asyncio.create_task(client.close())
    await asyncio.wait_for(consumer.started.wait(), timeout=0.5)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    discarding = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await asyncio.sleep(0)
    assert not discarding.done()
    consumer.release.set()
    await discarding
    await client.close()

    assert consumer.calls == 1
    assert len(guard.forgotten) == 1
    assert _live_handles(client) == {}


@pytest.mark.asyncio
async def test_track_resource_rejects_closed_or_foreign_generation() -> None:
    client, _, _, _ = _seeded_client()
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    generation = client._KafkaClient__active  # type: ignore[attr-defined]
    assert generation is not None

    async def release() -> bool:
        return True

    closed = kafka_module._KafkaGeneration(guard=_Guard(), state="closed", seeded=True)
    with pytest.raises(RuntimeError):
        client._KafkaClient__track_resource(  # type: ignore[attr-defined]
            closed, object(), "consumer", release, "closed"
        )

    foreign = kafka_module._KafkaGeneration(guard=_Guard(), state="ready", seeded=True)
    with pytest.raises(RuntimeError):
        client._KafkaClient__track_resource(  # type: ignore[attr-defined]
            foreign, object(), "consumer", release, "foreign"
        )


@pytest.mark.asyncio
async def test_get_consumer_rechecks_readiness_after_cached_lock() -> None:
    client, _, _, _ = _seeded_client()
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    generation = client._KafkaClient__active  # type: ignore[attr-defined]
    assert generation is not None
    cached = _PooledConsumer()
    generation.consumers[("g", "m", ("t",))] = cached

    class _ClosingLock:
        async def __aenter__(self) -> None:
            generation.state = "closing"

        async def __aexit__(self, *args: object) -> None:
            del args

    client._KafkaClient__consumer_lock = _ClosingLock()  # type: ignore[attr-defined]
    with pytest.raises(CoreException):
        await client.get_consumer(group="g", member="m", topics=["t"])
    assert cached.calls == 0
    assert generation.leases == 0


@pytest.mark.asyncio
async def test_discard_consumer_clears_stale_view() -> None:
    client, _, _, _ = _seeded_client()
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    generation = client._KafkaClient__active  # type: ignore[attr-defined]
    assert generation is not None
    generation.seeded = False
    consumer = _PooledConsumer()
    generation.consumers["k"] = consumer
    client._KafkaClient__consumers = {"stale": consumer}  # type: ignore[attr-defined]
    client._KafkaClient__track_resource(  # type: ignore[attr-defined]
        generation, consumer, "consumer", consumer.stop, "test"
    )

    await client.discard_consumer(consumer)  # type: ignore[arg-type]

    assert consumer.calls == 1
    assert generation.consumers == {}
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]
