"""Cancellation during Kafka close must not lose resources it has not released."""

import asyncio
from contextlib import contextmanager
from typing import Any

import pytest

pytest.importorskip("aiokafka")

from forze.application.contracts.transport import TransportPolicy
from forze.base.exceptions import CoreException
from forze_kafka.kernel.client import KafkaClient
from forze_kafka.kernel.client import client as kafka_module

# ----------------------- #


class _StopRecorder:
    def __init__(self, *, hang_first: bool = False) -> None:
        self.calls = 0
        self.hang_first = hang_first
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def stop(self) -> None:
        self.calls += 1
        if self.hang_first and self.calls == 1:
            self.started.set()
            await self.release.wait()

    async def close(self) -> None:
        self.calls += 1
        if self.hang_first and self.calls == 1:
            self.started.set()
            await self.release.wait()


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
            await self.release.wait()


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


class _CancelOnFirstLock:
    async def __aenter__(self) -> None:
        raise asyncio.CancelledError

    async def __aexit__(self, *args: object) -> None:
        pass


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


def _forgotten_once(owners: list[Any]) -> Any:
    assert len(owners) == 1
    owner = owners[0]
    assert not isinstance(owner, int)
    assert type(owner).__name__ == "_KafkaGeneration"
    return owner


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

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not retry.done()

    slow.release.set()
    await retry

    assert slow.calls == 1
    assert other.calls == 1
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]
    assert producer.calls == 1
    assert admin.calls == 1
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_producer_stop_clears_producer_and_second_close_awaits_release() -> None:
    consumer = _Consumer()
    producer = _Producer(hang_first=True)
    admin = _Admin()
    client, guard = _client(
        consumers={("g", "a", ("t",)): consumer},
        producer=producer,
        admin=admin,
    )

    await _cancel_close(client, producer.started)

    assert client._KafkaClient__producer is None  # type: ignore[attr-defined]
    assert id(producer) in client._KafkaClient__shutdowns  # type: ignore[attr-defined]
    assert guard.forgotten == []

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not retry.done()

    producer.release.set()
    await retry

    assert producer.calls == 1
    assert client._KafkaClient__producer is None  # type: ignore[attr-defined]
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_admin_close_clears_admin_and_second_close_awaits_release() -> None:
    consumer = _Consumer()
    producer = _Producer()
    admin = _Admin(hang_first=True)
    client, guard = _client(
        consumers={("g", "a", ("t",)): consumer},
        producer=producer,
        admin=admin,
    )

    await _cancel_close(client, admin.started)

    assert client._KafkaClient__admin is None  # type: ignore[attr-defined]
    assert id(admin) in client._KafkaClient__shutdowns  # type: ignore[attr-defined]
    assert guard.forgotten == []

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not retry.done()

    admin.release.set()
    await retry

    assert admin.calls == 1
    assert producer.calls == 1
    assert consumer.calls == 1
    assert client._KafkaClient__admin is None  # type: ignore[attr-defined]
    _forgotten_once(guard.forgotten)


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

    assert consumer.calls == 0
    assert set(client._KafkaClient__consumers) == {("g", "a", ("t",))}  # type: ignore[attr-defined]
    assert producer.calls == 0
    assert admin.calls == 0
    assert guard.forgotten == []

    await client.close()

    assert consumer.calls == 1
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]
    assert producer.calls == 1
    assert admin.calls == 1
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_close_snapshot_keeps_resources_and_guard_for_retry() -> None:
    consumer = _Consumer()
    producer = _Producer()
    admin = _Admin()
    client, guard = _client(
        consumers={("g", "a", ("t",)): consumer},
        producer=producer,
        admin=admin,
    )
    client._KafkaClient__consumer_lock = _CancelOnFirstLock()  # type: ignore[attr-defined]

    with pytest.raises(asyncio.CancelledError):
        await client.close()

    assert consumer.calls == 0
    assert producer.calls == 0
    assert admin.calls == 0
    assert guard.forgotten == []

    client._KafkaClient__consumer_lock = asyncio.Lock()  # type: ignore[attr-defined]
    await client.close()

    assert consumer.calls == 1
    assert producer.calls == 1
    assert admin.calls == 1
    _forgotten_once(guard.forgotten)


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
async def test_discard_consumer_evicts_before_stop_and_retry_awaits_release() -> None:
    consumer = _Consumer(hang_first=True)
    key = ("g", "a", ("t",))
    client, _ = _client(consumers={key: consumer})

    task = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await consumer.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]

    retry = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await asyncio.sleep(0)
    assert not retry.done()

    consumer.release.set()
    await retry

    assert consumer.calls == 1
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]


class _ClosedBeforeCleanup:
    """Mimic aiokafka: mark closed before awaiting cleanup; a later stop no-ops."""

    def __init__(self) -> None:
        self._closed = False
        self.calls = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.completed = False

    async def stop(self) -> None:
        self.calls += 1

        if self._closed:
            return

        self._closed = True
        self.started.set()
        await self.release.wait()
        self.completed = True


class _ClosedBeforeCleanupAdmin(_ClosedBeforeCleanup):
    async def close(self) -> None:
        await self.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["consumer", "producer", "admin"])
async def test_retried_close_waits_for_interrupted_release(kind: str) -> None:
    late = _ClosedBeforeCleanup()
    consumer = producer = admin = None

    if kind == "consumer":
        consumer = late
    elif kind == "producer":
        producer = late
    else:
        admin = _ClosedBeforeCleanupAdmin()
        admin.release = late.release
        admin.started = late.started
        admin.completed = False
        late = admin

    client, guard = _client(
        consumers={("g", "a", ("t",)): consumer} if consumer is not None else {},
        producer=producer,  # type: ignore[arg-type]
        admin=admin,  # type: ignore[arg-type]
    )

    task = asyncio.create_task(client.close())
    await late.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert guard.forgotten == []
    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)

    # The retry must still be waiting for the original release, not treat the no-op second
    # stop/close as completion and drop the cache entry / guard evidence.
    assert not retry.done()

    late.release.set()
    await retry

    assert late.completed is True
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]
    assert client._KafkaClient__producer is None  # type: ignore[attr-defined]
    assert client._KafkaClient__admin is None  # type: ignore[attr-defined]
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_discard_never_leaves_stopped_consumer_pooled() -> None:
    consumer = _ClosedBeforeCleanup()
    key = ("g", "a", ("t",))
    client, _ = _client(consumers={key: consumer})

    task = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await consumer.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert key not in client._KafkaClient__consumers  # type: ignore[attr-defined]

    retry = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await asyncio.sleep(0)
    assert not retry.done()

    consumer.release.set()
    await retry

    assert consumer.completed is True
    assert client._KafkaClient__consumers == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_close_waits_for_cancelled_discard_release_before_forgetting_guard() -> None:
    consumer = _ClosedBeforeCleanup()
    key = ("g", "a", ("t",))
    client, guard = _client(consumers={key: consumer})

    discard = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await consumer.started.wait()
    discard.cancel()
    with pytest.raises(asyncio.CancelledError):
        await discard

    assert key not in client._KafkaClient__consumers  # type: ignore[attr-defined]

    closing = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not closing.done()
    assert guard.forgotten == []

    consumer.release.set()
    await closing

    assert consumer.completed is True
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_close_cancelled_while_awaiting_evicted_consumer_keeps_guard_for_retry() -> None:
    consumer = _ClosedBeforeCleanup()
    key = ("g", "a", ("t",))
    client, guard = _client(consumers={key: consumer})

    discard = asyncio.create_task(client.discard_consumer(consumer))  # type: ignore[arg-type]
    await consumer.started.wait()
    discard.cancel()
    with pytest.raises(asyncio.CancelledError):
        await discard

    closing = asyncio.create_task(client.close())
    await asyncio.sleep(0)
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
    assert consumer.completed is True
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_cancelled_close_evicts_interrupted_consumer_from_pool() -> None:
    consumer = _ClosedBeforeCleanup()
    key = ("g", "a", ("t",))
    client, guard = _client(consumers={key: consumer})

    await _cancel_close(client, consumer.started)

    assert key not in client._KafkaClient__consumers  # type: ignore[attr-defined]
    assert id(consumer) in client._KafkaClient__shutdowns  # type: ignore[attr-defined]
    assert guard.forgotten == []

    retry = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    assert not retry.done()

    consumer.release.set()
    await retry

    assert consumer.completed is True
    assert client._KafkaClient__shutdowns == {}  # type: ignore[attr-defined]
    _forgotten_once(guard.forgotten)


class _FreshProducer:
    started = False

    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.stopped = False

    async def start(self) -> None:
        type(self).started = True

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(self, *args: object, **kwargs: object) -> str:
        del args, kwargs
        return "sent"


class _FreshAdmin:
    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.closed = False

    async def start(self) -> None:
        pass

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_cancelled_producer_stop_clears_readiness_and_initialize_rebuilds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = _ClosedBeforeCleanup()
    client = KafkaClient()
    client._KafkaClient__producer = old  # type: ignore[attr-defined]
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _FreshProducer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _FreshAdmin)

    await _cancel_close(client, old.started)

    assert client._KafkaClient__producer is None  # type: ignore[attr-defined]
    assert await client.health() == ("Kafka", False)
    with pytest.raises(CoreException):
        await client.send("t", b"v")

    await client.initialize("broker.example:9092")

    producer = client._KafkaClient__producer  # type: ignore[attr-defined]
    assert isinstance(producer, _FreshProducer)
    assert await client.health() == ("Kafka", True)
    assert await client.send("t", b"v") == "sent"
    assert isinstance(await client.admin(), _FreshAdmin)

    old.release.set()
    await client.close()
    assert producer.stopped is True


@pytest.mark.asyncio
async def test_cancelled_admin_close_clears_readiness_and_initialize_rebuilds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = _Admin(hang_first=True)
    client = KafkaClient()
    client._KafkaClient__admin = old  # type: ignore[attr-defined]
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _FreshProducer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _FreshAdmin)

    await _cancel_close(client, old.started)

    assert client._KafkaClient__admin is None  # type: ignore[attr-defined]
    with pytest.raises(CoreException):
        await client.admin()

    await client.initialize("broker.example:9092")

    admin = await client.admin()
    assert isinstance(admin, _FreshAdmin)

    old.release.set()
    await client.close()
    assert admin.closed is True


class _FailOnceResource:
    def __init__(self, failure: BaseException) -> None:
        self.failure = failure
        self.calls = 0
        self.released = False

    async def stop(self) -> None:
        self.calls += 1

        if self.calls == 1:
            raise self.failure

        self.released = True

    async def close(self) -> None:
        await self.stop()


class _FailTwiceResource(_FailOnceResource):
    async def stop(self) -> None:
        self.calls += 1

        if self.calls <= 2:
            raise self.failure

        self.released = True


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["consumer", "producer", "admin"])
@pytest.mark.parametrize(
    "failure",
    [lambda: asyncio.CancelledError(), lambda: RuntimeError("stop failed")],
    ids=["cancelled", "error"],
)
async def test_failed_shutdown_task_is_retried_by_second_close(
    kind: str,
    failure: Any,
) -> None:
    resource = _FailOnceResource(failure())
    client, guard = _client(
        consumers={("g", "a", ("t",)): resource} if kind == "consumer" else {},
        producer=resource if kind == "producer" else None,
        admin=resource if kind == "admin" else None,
    )

    await client.close()

    assert resource.calls == 1
    assert resource.released is False
    assert client._KafkaClient__shutdowns  # type: ignore[attr-defined]
    assert guard.forgotten == []

    await client.close()

    assert resource.calls == 2
    assert resource.released is True
    assert client._KafkaClient__shutdowns == {}  # type: ignore[attr-defined]
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_shutdown_failing_twice_stays_retryable() -> None:
    resource = _FailTwiceResource(asyncio.CancelledError())
    client, guard = _client(consumers={("g", "a", ("t",)): resource})

    await client.close()

    assert resource.calls == 1
    assert resource.released is False
    assert guard.forgotten == []

    await client.close()

    assert resource.calls == 2
    assert resource.released is False
    assert client._KafkaClient__shutdowns  # type: ignore[attr-defined]
    assert guard.forgotten == []

    await client.close()

    assert resource.calls == 3
    assert resource.released is True
    assert client._KafkaClient__shutdowns == {}  # type: ignore[attr-defined]
    _forgotten_once(guard.forgotten)


class _EvidenceGuard:
    def __init__(self, evidence: object) -> None:
        self.evidence = evidence
        self.forgotten: list[int] = []

    def forget(self, owner: int) -> None:
        self.forgotten.append(owner)


class _AdmittingGuard(_EvidenceGuard):
    def __init__(self, evidence: object) -> None:
        super().__init__(evidence)
        self.admits = 0

    def admit(self, leg: object, *, owner: int, context: object) -> None:
        del leg, owner, context
        self.admits += 1


@pytest.mark.asyncio
async def test_retired_guard_cleanup_keeps_active_evidence() -> None:
    evidence = object()
    active = _EvidenceGuard(evidence)
    shared = _EvidenceGuard(evidence)
    stale = _EvidenceGuard(object())
    client, _ = _client(producer=_Producer(), guard=active)  # type: ignore[arg-type]
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    generation = client._KafkaClient__generations[0]  # type: ignore[attr-defined]
    generation.bind(shared)

    await client.close()

    assert _forgotten_once(active.forgotten) is generation
    assert _forgotten_once(shared.forgotten) is generation
    assert stale.forgotten == []


@pytest.mark.asyncio
async def test_background_shutdown_completion_forgets_active_guard() -> None:
    producer = _ClosedBeforeCleanup()
    client, guard = _client(producer=producer)  # type: ignore[arg-type]

    await _cancel_close(client, producer.started)

    assert guard.forgotten == []

    producer.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert producer.completed is True
    _forgotten_once(guard.forgotten)


@pytest.mark.asyncio
async def test_background_shutdown_completion_forgets_both_active_guards() -> None:
    producer = _ClosedBeforeCleanup()
    client, guard = _client(producer=producer)  # type: ignore[arg-type]
    other = _Guard()
    client._KafkaClient__consumer_guard = other  # type: ignore[attr-defined]

    await _cancel_close(client, producer.started)

    assert guard.forgotten == []
    assert other.forgotten == []

    producer.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten and other.forgotten:
            break

    assert _forgotten_once(guard.forgotten) is _forgotten_once(other.forgotten)


@pytest.mark.asyncio
async def test_consumer_admission_protects_background_guard_cleanup() -> None:
    admin = _ClosedBeforeCleanupAdmin()
    guard = _AdmittingGuard(object())
    client, _ = _client(admin=admin, guard=guard)  # type: ignore[arg-type]
    client._KafkaClient__leg = object()  # type: ignore[attr-defined]

    await _cancel_close(client, admin.started)

    assert guard.forgotten == []
    with pytest.raises(CoreException):
        client._KafkaClient__admit_consumer()  # type: ignore[attr-defined]

    assert guard.admits == 0

    admin.release.set()

    for _ in range(50):
        await asyncio.sleep(0)

        if admin.completed and guard.forgotten:
            break

    await asyncio.sleep(0)

    assert admin.completed is True
    assert client._KafkaClient__shutdowns == {}  # type: ignore[attr-defined]
    _forgotten_once(guard.forgotten)


class _SetupEvidence:
    def __init__(self) -> None:
        self.forgotten: list[int] = []

    def admitted(
        self,
        leg: Any,
        policy: Any,
        *,
        tenant: Any = None,
        context: Any = None,
        refusing: bool = False,
        alternative: bool = False,
    ) -> bool:
        del leg, policy, tenant, context, refusing, alternative
        return True

    def forget(self, owner: int) -> None:
        self.forgotten.append(owner)


class _SetupProducer:
    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.start_started = asyncio.Event()
        self.start_release = asyncio.Event()
        self.stop_started = asyncio.Event()
        self.stop_release = asyncio.Event()
        self.blocking_start = False
        self.blocking_stop = False
        self.stopped = False

    async def start(self) -> None:
        self.start_started.set()

        if self.blocking_start:
            await self.start_release.wait()

    async def stop(self) -> None:
        self.stop_started.set()

        if self.blocking_stop:
            await self.stop_release.wait()

        self.stopped = True


class _SetupAdmin:
    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.start_started = asyncio.Event()
        self.start_release = asyncio.Event()
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.blocking_start = False
        self.blocking_close = False
        self.closed = False

    async def start(self) -> None:
        self.start_started.set()

        if self.blocking_start:
            await self.start_release.wait()

    async def close(self) -> None:
        self.close_started.set()

        if self.blocking_close:
            await self.close_release.wait()

        self.closed = True


@pytest.mark.asyncio
async def test_cancelled_initialize_producer_start_keeps_evidence_until_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from forze.application.contracts.transport import TransportGuard

    evidence = _SetupEvidence()
    guard = TransportGuard(evidence=evidence)  # type: ignore[arg-type]
    producer = _SetupProducer()
    producer.blocking_start = True
    producer.blocking_stop = True
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _SetupAdmin)
    client = KafkaClient()
    task = asyncio.create_task(
        client.initialize(
            "broker.example:9093",
            transport_guard=guard,
            transport_target="forze_kafka:KafkaClient",
        )
    )
    await producer.start_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    await asyncio.wait_for(producer.stop_started.wait(), 1)
    assert evidence.forgotten == []

    producer.stop_release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if evidence.forgotten:
            break

    assert producer.stopped is True
    _forgotten_once(evidence.forgotten)
    await client.close()


@pytest.mark.asyncio
async def test_cancelled_initialize_admin_start_keeps_evidence_until_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from forze.application.contracts.transport import TransportGuard

    evidence = _SetupEvidence()
    guard = TransportGuard(evidence=evidence)  # type: ignore[arg-type]
    producer = _SetupProducer()
    admin = _SetupAdmin()
    admin.blocking_start = True
    admin.blocking_close = True
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", lambda *a, **k: admin)
    client = KafkaClient()
    task = asyncio.create_task(
        client.initialize(
            "broker.example:9093",
            transport_guard=guard,
            transport_target="forze_kafka:KafkaClient",
        )
    )
    await admin.start_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    await asyncio.wait_for(admin.close_started.wait(), 1)
    assert evidence.forgotten == []
    assert producer.stopped is True

    admin.close_release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if evidence.forgotten:
            break

    assert admin.closed is True
    _forgotten_once(evidence.forgotten)
    await client.close()


@pytest.mark.asyncio
async def test_cancelled_reinit_keeps_active_guard_evidence_until_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from forze.application.contracts.transport import TransportGuard

    evidence = _SetupEvidence()
    guard = TransportGuard(evidence=evidence)  # type: ignore[arg-type]
    client = KafkaClient()
    client._KafkaClient__guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__consumer_guard = guard  # type: ignore[attr-defined]
    client._KafkaClient__ensure_seeded_generation()  # type: ignore[attr-defined]
    old_token = client._KafkaClient__generations[0]  # type: ignore[attr-defined]
    producer = _SetupProducer()
    producer.blocking_start = True
    producer.blocking_stop = True
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _SetupAdmin)
    task = asyncio.create_task(
        client.initialize(
            "broker.example:9093",
            transport_guard=guard,
            transport_target="forze_kafka:KafkaClient",
        )
    )
    await producer.start_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    await asyncio.wait_for(producer.stop_started.wait(), 1)
    assert evidence.forgotten == []

    producer.stop_release.set()
    for _ in range(50):
        await asyncio.sleep(0)

        if evidence.forgotten:
            break

    failed_token = _forgotten_once(evidence.forgotten)
    assert failed_token is not old_token
    assert old_token not in evidence.forgotten

    await client.close()
    assert old_token in evidence.forgotten
    assert len(evidence.forgotten) == 2


# ----------------------- #
# Whole-class teardown probes (P1, P2, P6, P7).


class _SharedEvidence:
    def __init__(self) -> None:
        self.owners: set[Any] = set()

    def shortfall(self, target: str, origin: tuple[str, int], context: Any) -> str | None:
        del target, origin, context
        return None


class _TokenGuard:
    def __init__(self, evidence: _SharedEvidence) -> None:
        self.policy = TransportPolicy()
        self.evidence = evidence
        self.forgotten: list[Any] = []
        self.admits = 0

    def policy_for(self, target: str) -> TransportPolicy:
        del target
        return self.policy

    def check(self, leg: object) -> None:
        del leg

    @contextmanager
    def changing(self, replacement: object):
        del replacement
        yield

    def admit(
        self,
        leg: object,
        *,
        owner: Any = None,
        context: object = None,
        alternative: bool = False,
        **kwargs: Any,
    ) -> None:
        del leg, context, alternative, kwargs
        self.admits += 1
        self.evidence.owners.add(owner)

    def forget(self, owner: Any) -> None:
        self.forgotten.append(owner)
        self.evidence.owners.discard(owner)


class _FailStartProducer:
    def __init__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.stopped = False

    async def start(self) -> None:
        raise RuntimeError("replacement start failed")

    async def stop(self) -> None:
        self.stopped = True


class _FailStartAdmin(_SetupAdmin):
    async def start(self) -> None:
        raise RuntimeError("replacement admin start failed")


class _LatchAfterFailure:
    def __init__(self) -> None:
        self._closed = False
        self.calls = 0

    async def stop(self) -> None:
        self.calls += 1

        if self._closed:
            return

        self._closed = True
        raise RuntimeError("stop failed after latch")


@pytest.mark.asyncio
async def test_p1_shared_evidence_keeps_live_old_token_when_replacement_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence = _SharedEvidence()
    old_guard = _TokenGuard(evidence)
    new_guard = _TokenGuard(evidence)
    old_producer = _SetupProducer()
    old_producer.blocking_stop = True
    old_admin = _SetupAdmin()
    new_producer = _FailStartProducer()
    new_admin = _SetupAdmin()
    producers = iter([old_producer, new_producer])
    admins = iter([old_admin, new_admin])
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: next(producers))
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", lambda *a, **k: next(admins))
    client = KafkaClient()
    await client.initialize(
        "broker.example:9093",
        transport_guard=old_guard,
        transport_target="forze_kafka:KafkaClient",
    )
    old_token = next(iter(evidence.owners))

    closing = asyncio.create_task(client.close())
    await old_producer.stop_started.wait()
    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await closing

    assert evidence.owners == {old_token}

    with pytest.raises(RuntimeError, match="replacement start failed"):
        await client.initialize(
            "broker.example:9093",
            transport_guard=new_guard,
            transport_target="forze_kafka:KafkaClient",
        )

    for _ in range(50):
        await asyncio.sleep(0)

        if new_guard.forgotten:
            break

    assert len(new_guard.forgotten) == 1
    new_token = new_guard.forgotten[0]
    assert new_token is not old_token
    assert evidence.owners == {old_token}

    old_producer.stop_release.set()
    await client.close()
    assert evidence.owners == set()


@pytest.mark.asyncio
async def test_p2_latched_kafka_stop_never_reports_release_or_forgets_guard() -> None:
    resource = _LatchAfterFailure()
    client, guard = _client(producer=resource)  # type: ignore[arg-type]

    await client.close()
    assert resource.calls == 1
    assert client._KafkaClient__shutdowns  # type: ignore[attr-defined]
    assert guard.forgotten == []

    await client.close()
    assert resource.calls == 1
    assert client._KafkaClient__shutdowns  # type: ignore[attr-defined]
    assert guard.forgotten == []


class _BlockingConsumer:
    def __init__(self) -> None:
        self.start_started = asyncio.Event()
        self.start_release = asyncio.Event()
        self.stopped = asyncio.Event()
        self.stop_calls = 0

    def subscribe(self, **kwargs: object) -> None:
        del kwargs

    async def start(self) -> None:
        self.start_started.set()
        await self.start_release.wait()

    async def stop(self) -> None:
        self.stop_calls += 1
        self.stopped.set()


@pytest.mark.asyncio
async def test_p6_consumer_start_lease_blocks_forget_and_stops_after_closing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guard = _TokenGuard(_SharedEvidence())
    producer = _SetupProducer()
    admin = _SetupAdmin()
    consumer = _BlockingConsumer()
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", lambda *a, **k: admin)
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    client = KafkaClient()
    await client.initialize(
        "broker.example:9093",
        transport_guard=guard,
        transport_target="forze_kafka:KafkaClient",
    )
    token = next(iter(guard.evidence.owners))

    creating = asyncio.create_task(client.get_consumer(group="g", member="m", topics=["t"]))
    await consumer.start_started.wait()
    closing = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert not closing.done()
    assert guard.forgotten == []

    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await closing

    assert guard.forgotten == []
    consumer.start_release.set()

    with pytest.raises(CoreException):
        await creating

    await consumer.stopped.wait()
    assert consumer.stop_calls == 1
    assert guard.forgotten == []

    await client.close()
    assert guard.forgotten == [token]


@pytest.mark.asyncio
async def test_p7_failed_replacement_keeps_old_evidence_and_retained_handles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    evidence = _SharedEvidence()
    guard = _TokenGuard(evidence)
    old_producer = _SetupProducer()
    old_admin = _SetupAdmin()
    old_admin.blocking_close = True
    new_producer = _SetupProducer()
    new_admin = _FailStartAdmin()
    producers = iter([old_producer, new_producer])
    admins = iter([old_admin, new_admin])
    monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: next(producers))
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", lambda *a, **k: next(admins))
    client = KafkaClient()
    await client.initialize(
        "broker.example:9093",
        transport_guard=guard,
        transport_target="forze_kafka:KafkaClient",
    )
    old_token = next(iter(evidence.owners))

    closing = asyncio.create_task(client.close())
    await old_admin.close_started.wait()
    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await closing

    retained = set(client._KafkaClient__shutdowns)  # type: ignore[attr-defined]
    assert id(old_admin) in retained
    assert evidence.owners == {old_token}

    with pytest.raises(RuntimeError, match="replacement admin start failed"):
        await client.initialize(
            "broker.example:9093",
            transport_guard=guard,
            transport_target="forze_kafka:KafkaClient",
        )

    for _ in range(50):
        await asyncio.sleep(0)

        if guard.forgotten:
            break

    assert len(guard.forgotten) == 1
    new_token = guard.forgotten[0]
    assert new_token is not old_token
    assert evidence.owners == {old_token}
    assert new_producer.stopped is True
    assert id(old_admin) in client._KafkaClient__shutdowns  # type: ignore[attr-defined]

    old_admin.close_release.set()
    await client.close()
    assert evidence.owners == set()
    assert client._KafkaClient__shutdowns == {}  # type: ignore[attr-defined]
