"""Branch coverage for Kafka generation teardown and data-plane guards."""

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from forze.base.exceptions import CoreException
from forze_kafka.kernel.client import KafkaClient, KafkaConfig
from forze_kafka.kernel.client import client as kafka_module
from forze_kafka.kernel.rebalance import KafkaCommitRebalanceListener


def _live_handles(client: KafkaClient) -> dict[int, Any]:
    return {
        id(handle.resource): handle
        for generation in client._KafkaClient__generations  # type: ignore[attr-defined]
        for handle in generation.ledger.live()
    }


class _Guard:
    def __init__(self) -> None:
        self.forgotten: list[Any] = []

    def forget(self, owner: Any) -> None:
        self.forgotten.append(owner)


class _Producer:
    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True


class _Admin:
    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.started = False
        self.closed = False

    async def start(self) -> None:
        self.started = True

    async def close(self) -> None:
        self.closed = True


class _Consumer:
    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.topics: list[str] | None = None
        self.listener: object = None
        self.stopped = False

    def subscribe(self, *, topics: list[str], listener: object = None) -> None:
        self.topics = topics
        self.listener = listener

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        self.stopped = True


class _BlockingConsumer(_Consumer):
    def __init__(self, *args: object, **kwargs: object) -> None:
        super().__init__(*args, **kwargs)
        self.start_started = asyncio.Event()
        self.start_release = asyncio.Event()

    async def start(self) -> None:
        self.start_started.set()
        await self.start_release.wait()


class _Sender:
    def __init__(self, *, with_task: bool) -> None:
        self.sender_task = asyncio.create_task(asyncio.sleep(0)) if with_task else None
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _Accumulator:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _Closeable:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_continue_release_closes_sender_accumulator_and_direct_client() -> None:
    sender = _Sender(with_task=True)
    accumulator = _Accumulator()
    client = _Closeable()
    resource = SimpleNamespace(
        _closed=True,
        _sender=sender,
        _message_accumulator=accumulator,
        client=client,
    )
    kafka = KafkaClient()

    assert await kafka._KafkaClient__continue_release(resource) is True  # type: ignore[attr-defined]
    assert sender.closed is True
    assert accumulator.closed is True
    assert client.closed is True


@pytest.mark.asyncio
async def test_continue_release_sender_without_client_returns_false() -> None:
    sender = _Sender(with_task=False)
    resource = SimpleNamespace(_closed=True, _sender=sender, _client=None)
    kafka = KafkaClient()

    assert await kafka._KafkaClient__continue_release(resource) is False  # type: ignore[attr-defined]
    assert sender.closed is True


@pytest.mark.asyncio
async def test_continue_release_closes_consumer_components() -> None:
    coordinator = _Closeable()
    fetcher = _Closeable()
    resource = SimpleNamespace(_closed=True, _coordinator=coordinator, _fetcher=None)
    kafka = KafkaClient()

    assert await kafka._KafkaClient__continue_release(resource) is True  # type: ignore[attr-defined]
    assert coordinator.closed is True

    empty = SimpleNamespace(_closed=True, _coordinator=None, _fetcher=None)
    assert await kafka._KafkaClient__continue_release(empty) is False  # type: ignore[attr-defined]

    fetcher_resource = SimpleNamespace(
        _closed=True,
        _coordinator=None,
        _fetcher=fetcher,
        _client=_Closeable(),
    )
    assert await kafka._KafkaClient__continue_release(fetcher_resource) is True  # type: ignore[attr-defined]
    assert fetcher.closed is True


@pytest.mark.asyncio
async def test_continue_release_plain_client_paths() -> None:
    client = _Closeable()
    kafka = KafkaClient()

    resource = SimpleNamespace(_closed=True, _client=client)
    assert await kafka._KafkaClient__continue_release(resource) is True  # type: ignore[attr-defined]
    assert client.closed is True

    missing = SimpleNamespace(_closed=True, _client=None)
    assert await kafka._KafkaClient__continue_release(missing) is False  # type: ignore[attr-defined]

    bare = SimpleNamespace(_closed=True)
    assert await kafka._KafkaClient__continue_release(bare) is False  # type: ignore[attr-defined]

    resource._client = client
    resource.client = None
    assert await kafka._KafkaClient__continue_release(resource) is True  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_latched_stop_retry_continues_lower_level_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sender = _Sender(with_task=False)
    direct_client = _Closeable()
    producer = SimpleNamespace(
        _closed=False,
        _sender=sender,
        client=direct_client,
        calls=0,
        async_stop=None,
    )

    async def stop() -> None:
        producer.calls += 1
        if producer._closed:
            return
        producer._closed = True
        raise RuntimeError("stop failed after latch")

    producer.stop = stop  # type: ignore[attr-defined]
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _Producer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _Admin)
    guard = _Guard()
    client = KafkaClient()
    client._KafkaClient__guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__producer = producer  # type: ignore[attr-defined]

    await client.close()
    assert producer.calls == 1
    assert guard.forgotten == []
    assert _live_handles(client)

    await client.close()
    assert producer.calls == 1
    assert sender.closed is True
    assert direct_client.closed is True
    assert _live_handles(client) == {}
    assert guard.forgotten


@pytest.mark.asyncio
async def test_seeded_generation_syncs_late_private_resources() -> None:
    guard = _Guard()
    client = KafkaClient()
    client._KafkaClient__guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    producer = _Producer()
    admin = _Admin()
    consumer = _Consumer()
    client._KafkaClient__producer = producer  # type: ignore[attr-defined]
    client._KafkaClient__admin = admin  # type: ignore[attr-defined]
    client._KafkaClient__consumers = {("g", "m", ("t",)): consumer}  # type: ignore[attr-defined]

    await client.close()

    assert producer.stopped is True
    assert admin.closed is True
    assert consumer.stopped is True
    assert guard.forgotten


@pytest.mark.asyncio
async def test_close_removes_consumers_from_active_and_retired_generations() -> None:
    guard = _Guard()
    old_consumer = _Consumer()
    active_consumer = _Consumer()
    old_gen = kafka_module._KafkaGeneration(
        guard=guard,
        state="closing",
        consumers={("g", "old", ("t",)): old_consumer},
        seeded=True,
    )
    active_gen = kafka_module._KafkaGeneration(
        guard=guard,
        state="ready",
        consumers={("g", "new", ("t",)): active_consumer},
        seeded=True,
    )
    old_gen.bind(guard)
    active_gen.bind(guard)
    client = KafkaClient()
    client._KafkaClient__guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__generations = [old_gen, active_gen]  # type: ignore[attr-defined]
    client._KafkaClient__active = active_gen  # type: ignore[attr-defined]
    client._KafkaClient__consumers = active_gen.consumers  # type: ignore[attr-defined]

    await client.close()

    assert old_consumer.stopped is True
    assert active_consumer.stopped is True
    assert guard.forgotten == [old_gen, active_gen]


@pytest.mark.asyncio
async def test_lease_release_keeps_idle_cleared_until_last_lease() -> None:
    guard = _Guard()
    generation = kafka_module._KafkaGeneration(guard=guard, state="ready", seeded=True)
    client = KafkaClient()

    client._KafkaClient__acquire_lease(generation)  # type: ignore[attr-defined]
    client._KafkaClient__acquire_lease(generation)  # type: ignore[attr-defined]
    client._KafkaClient__release_lease(generation)  # type: ignore[attr-defined]
    assert generation.leases_idle.is_set() is False
    client._KafkaClient__release_lease(generation)  # type: ignore[attr-defined]
    assert generation.leases_idle.is_set() is True


@pytest.mark.asyncio
async def test_get_consumer_binds_rebalance_listener(monkeypatch: pytest.MonkeyPatch) -> None:
    producer = _Producer()
    admin = _Admin()
    consumer = _Consumer()
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", lambda *a, **k: admin)
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    listener = KafkaCommitRebalanceListener(on_revoke=lambda _: None)
    client = KafkaClient()
    await client.initialize(
        "broker.example:9093",
        config=KafkaConfig(),
    )

    got = await client.get_consumer(
        group="g",
        member="m",
        topics=["t"],
        listener=listener,
    )

    assert got is consumer
    assert listener.consumer is consumer
    await client.discard_consumer(consumer)
    await client.close()


@pytest.mark.asyncio
async def test_transient_consumer_started_after_closing_is_stopped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _Producer()
    admin = _Admin()
    consumer = _BlockingConsumer()
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", lambda *a, **k: admin)
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    client = KafkaClient()
    await client.initialize("broker.example:9093")
    task = asyncio.create_task(client.new_transient_consumer())
    await consumer.start_started.wait()
    client._KafkaClient__active.state = "closing"  # type: ignore[attr-defined]
    consumer.start_release.set()

    with pytest.raises(CoreException):
        await task

    assert consumer.stopped is True
    await client.close()


@pytest.mark.asyncio
async def test_discard_consumer_without_state_and_with_split_view() -> None:
    client = KafkaClient()
    await client.discard_consumer(object())  # type: ignore[arg-type]

    consumer = _Consumer()
    key = ("g", "m", ("t",))
    client._KafkaClient__consumers = {key: consumer}  # type: ignore[attr-defined]
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    split = {key: consumer}
    client._KafkaClient__consumers = split  # type: ignore[attr-defined]

    await client.discard_consumer(consumer)  # type: ignore[arg-type]

    assert split == {}
    assert consumer.stopped is True
