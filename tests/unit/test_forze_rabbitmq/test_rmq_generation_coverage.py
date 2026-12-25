"""Branch coverage for RabbitMQ generation teardown and delivery settlement."""

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from forze.base.exceptions import CoreException
from forze_rabbitmq.kernel.client import RabbitMQClient, RabbitMQConfig
from forze_rabbitmq.kernel.client import client as rmq_module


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
        ack_hook: Any = None,
        nack_hook: Any = None,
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
        self.ack_hook = ack_hook
        self.nack_hook = nack_hook

    async def ack(self) -> None:
        self.ack_calls += 1
        if self.ack_hook is not None:
            self.ack_hook()
        if self.ack_error is not None:
            raise self.ack_error

    async def nack(self, requeue: bool = True) -> None:
        self.nack_calls.append(requeue)
        if self.nack_hook is not None:
            self.nack_hook(requeue)
        if self.nack_error is not None:
            raise self.nack_error


class _Channel:
    def __init__(self, *, closed: bool = False, on_declare: Any = None) -> None:
        self.is_closed = closed
        self.closed = closed
        self.close_calls = 0
        self.qos: int | None = None
        self.on_declare = on_declare

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True
        self.is_closed = True

    async def set_qos(self, prefetch_count: int) -> None:
        self.qos = prefetch_count

    async def declare_queue(self, queue: str, **kwargs: object) -> Any:
        del kwargs
        if self.on_declare is not None:
            self.on_declare()
        return SimpleNamespace(queue=queue)


class _Connection:
    def __init__(self) -> None:
        self.is_closed = False
        self.close_calls = 0
        self.channels: list[_Channel] = []
        self.on_declare: Any = None

    async def close(self) -> None:
        self.close_calls += 1
        self.is_closed = True

    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        channel = _Channel(on_declare=self.on_declare)
        self.channels.append(channel)
        return channel


class _ClosedChannelConnection(_Connection):
    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        channel = _Channel(closed=True)
        self.channels.append(channel)
        return channel


class _GateCloseConnection(_Connection):
    def __init__(self) -> None:
        super().__init__()
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()

    async def close(self) -> None:
        self.close_started.set()
        await self.close_release.wait()
        await super().close()


class _GateChannelConnection(_Connection):
    def __init__(self) -> None:
        super().__init__()
        self.channel_started = asyncio.Event()
        self.channel_release = asyncio.Event()

    async def channel(self, publisher_confirms: bool = True) -> _Channel:
        del publisher_confirms
        self.channel_started.set()
        await self.channel_release.wait()
        channel = _Channel()
        self.channels.append(channel)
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


def _add_delivery(
    client: RabbitMQClient,
    generation: Any,
    raw: _Raw,
    *,
    queue: str = "q",
    published: bool = False,
) -> Any:
    entry = rmq_module._PendingDelivery(
        queue=queue,
        raw=raw,
        connection_generation=generation,
        pending_generation=generation.pending_generation,
        published=published,
    )
    client._RabbitMQClient__pending[raw.message_id] = entry  # type: ignore[attr-defined]
    return entry


@pytest.mark.asyncio
async def test_seeded_generation_syncs_connection_and_pending_channel() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    generation = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    assert generation is not None
    assert generation.connection is None

    connection = _Connection()
    client._RabbitMQClient__connection = connection  # type: ignore[attr-defined]
    generation = client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    assert generation.connection is connection
    assert client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]

    channel = _Channel()
    client._RabbitMQClient__pending_channel = channel  # type: ignore[attr-defined]
    client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    assert generation.pending_channel is channel


@pytest.mark.asyncio
async def test_connection_handle_task_reuses_running_task() -> None:
    connection = _GateCloseConnection()
    client, guard, generation = _seed(connection=connection)
    handle = client._RabbitMQClient__connection_handles[0]  # type: ignore[attr-defined]

    first = client._RabbitMQClient__ensure_connection_handle_task(handle)  # type: ignore[attr-defined]
    await connection.close_started.wait()
    second = client._RabbitMQClient__ensure_connection_handle_task(handle)  # type: ignore[attr-defined]
    assert second is first

    generation.state = "closing"
    connection.close_release.set()
    assert await first is True
    assert guard.forgotten == [generation]
    assert handle not in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_connection_handle_retry_skips_released_close_and_handles_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _Connection()
    client, guard, generation = _seed(connection=connection)
    handle = client._RabbitMQClient__connection_handles[0]  # type: ignore[attr-defined]
    original_purge = RabbitMQClient._RabbitMQClient__purge_generation  # type: ignore[attr-defined]

    async def cancel_purge(self: RabbitMQClient, generation: Any) -> None:
        del self, generation
        raise asyncio.CancelledError

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__purge_generation", cancel_purge)
    first = client._RabbitMQClient__ensure_connection_handle_task(handle)  # type: ignore[attr-defined]
    assert await first is False
    assert handle.released is True
    assert handle.confirmed is False
    assert handle in client._RabbitMQClient__connection_handles  # type: ignore[attr-defined]
    assert guard.forgotten == []

    generation.state = "closing"
    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__purge_generation", original_purge)
    second = client._RabbitMQClient__ensure_connection_handle_task(handle)  # type: ignore[attr-defined]
    assert await second is True
    assert connection.close_calls == 1
    assert guard.forgotten == [generation]

    missing_client = RabbitMQClient()
    missing_client._RabbitMQClient__guard = _Guard()  # type: ignore[attr-defined]
    missing_generation = missing_client._RabbitMQClient__ensure_seeded_generation(force=True)  # type: ignore[attr-defined]
    missing_handle = rmq_module._RMQConnectionHandle(
        connection=_Connection(),
        token=missing_generation,
    )
    task = missing_client._RabbitMQClient__ensure_connection_handle_task(missing_handle)  # type: ignore[attr-defined]
    assert await task is True
    assert missing_client._RabbitMQClient__connection_handles == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_purge_task_cancelled_returns_false(monkeypatch: pytest.MonkeyPatch) -> None:
    client, _, generation = _seed()

    async def cancel_purge(self: RabbitMQClient, generation: Any) -> None:
        del self, generation
        raise asyncio.CancelledError

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__purge_generation", cancel_purge)
    task = client._RabbitMQClient__ensure_purge_task(generation)  # type: ignore[attr-defined]
    assert await task is False
    assert generation.purge_task is None


@pytest.mark.asyncio
async def test_health_healthy_and_racing_close() -> None:
    client, _, _generation = _seed(connection=_Connection())
    assert await client.health() == ("ok", True)
    assert client._RabbitMQClient__connection.channels[0].closed is True  # type: ignore[attr-defined]

    gate = _GateChannelConnection()
    client2, _, generation2 = _seed(connection=gate)
    health = asyncio.create_task(client2.health())
    await gate.channel_started.wait()
    generation2.state = "closing"
    gate.channel_release.set()
    status, healthy = await health
    assert healthy is False
    assert status
    assert gate.channels[0].closed is True


@pytest.mark.asyncio
async def test_open_channel_healthy_prefetch_and_racing_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _, _ = _seed(connection=_Connection())
    client._RabbitMQClient__config = RabbitMQConfig(prefetch_count=0)  # type: ignore[attr-defined]
    async with client.channel() as channel:
        assert channel.qos is None

    gate = _GateChannelConnection()
    client2, _, generation = _seed(connection=gate)
    entering = asyncio.create_task(client2.channel().__aenter__())
    await gate.channel_started.wait()
    generation.state = "closing"
    gate.channel_release.set()
    with pytest.raises(CoreException):
        await entering
    assert gate.channels[0].closed is True


@pytest.mark.asyncio
async def test_require_pending_channel_rejects_nonready_and_syncs_private() -> None:
    client, _, generation = _seed(connection=_Connection())
    generation.state = "closing"
    with pytest.raises(CoreException):
        await client._RabbitMQClient__require_pending_channel()  # type: ignore[attr-defined]

    generation.state = "ready"
    channel = _Channel()
    client._RabbitMQClient__pending_channel = channel  # type: ignore[attr-defined]
    got, _ = await client._RabbitMQClient__require_pending_channel()  # type: ignore[attr-defined]
    assert got is channel


@pytest.mark.asyncio
async def test_receive_and_consume_readiness_guards() -> None:
    connection = _Connection()
    client, _, generation = _seed(connection=connection)
    generation.state = "closing"
    with pytest.raises(CoreException):
        await client.receive("q")
    with pytest.raises(CoreException):
        async for _ in client.consume("q"):
            pass

    generation.state = "ready"
    connection.on_declare = lambda: setattr(generation, "state", "closing")
    assert await client.receive("q") == []

    generation.state = "ready"
    assert [message async for message in client.consume("q")] == []


@pytest.mark.asyncio
async def test_pending_lookup_liveness_and_ack_edges() -> None:
    client, guard, generation = _seed(connection=_Connection())
    raw = _Raw("a")
    _add_delivery(client, generation, raw)

    assert await client.ack("other", ["a"]) == 0
    assert await client.ack("q", ["missing"]) == 0

    other_raw = _Raw("a")
    other_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=other_raw,
        connection_generation=generation,
        pending_generation=generation.pending_generation,
    )
    assert client._RabbitMQClient__delivery_still_live_locked("a", other_entry) is False  # type: ignore[attr-defined]

    none_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=_Raw("b"),
        connection_generation=None,
        pending_generation=generation.pending_generation,
    )
    assert client._RabbitMQClient__delivery_still_live_locked("b", none_entry) is False  # type: ignore[attr-defined]

    other_generation = rmq_module._RMQGeneration(guard=guard, state="ready", seeded=True)
    foreign_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=_Raw("c"),
        connection_generation=other_generation,
        pending_generation=0,
    )
    client._RabbitMQClient__pending["c"] = foreign_entry  # type: ignore[attr-defined]
    assert client._RabbitMQClient__delivery_still_live_locked("c", foreign_entry) is False  # type: ignore[attr-defined]

    generation.state = "failed"
    failed_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=_Raw("d"),
        connection_generation=generation,
        pending_generation=generation.pending_generation,
    )
    client._RabbitMQClient__pending["d"] = failed_entry  # type: ignore[attr-defined]
    assert client._RabbitMQClient__delivery_still_live_locked("d", failed_entry) is False  # type: ignore[attr-defined]

    generation.state = "ready"
    stale_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=_Raw("e"),
        connection_generation=generation,
        pending_generation=generation.pending_generation + 1,
    )
    client._RabbitMQClient__pending["e"] = stale_entry  # type: ignore[attr-defined]
    assert client._RabbitMQClient__delivery_still_live_locked("e", stale_entry) is False  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_ack_published_failure_drops_or_leaves_when_removed() -> None:
    client, _, generation = _seed(connection=_Connection())
    raw = _Raw("a", ack_error=RuntimeError("ack failed"))
    _add_delivery(client, generation, raw, published=True)
    assert await client.ack("q", ["a"]) == 1

    removed = _Raw("b", ack_error=RuntimeError("ack failed"))
    removed.ack_hook = lambda: client._RabbitMQClient__pending.pop("b", None)  # type: ignore[attr-defined]
    _add_delivery(client, generation, removed, published=True)
    assert await client.ack("q", ["b"]) == 0

    canceled = _Raw("c", ack_error=asyncio.CancelledError())
    canceled_entry = _add_delivery(client, generation, canceled, published=True)
    with pytest.raises(asyncio.CancelledError):
        await client._RabbitMQClient__ack_published_entry("c", canceled_entry, "test")  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_nack_terminal_failure_and_drop_race() -> None:
    client, _, generation = _seed(connection=_Connection())
    failed = _Raw("a", nack_error=RuntimeError("nack failed"))
    _add_delivery(client, generation, failed)
    assert await client.nack("q", ["a"], requeue=False) == 0
    assert failed.nack_calls == [False]
    assert "a" in client._RabbitMQClient__pending  # type: ignore[attr-defined]

    removed = _Raw("b")
    removed.nack_hook = lambda requeue: client._RabbitMQClient__pending.pop("b", None)  # type: ignore[attr-defined]
    _add_delivery(client, generation, removed)
    assert await client.nack("q", ["b"], requeue=False) == 0
    assert removed.nack_calls == [False]


@pytest.mark.asyncio
async def test_nack_plain_unpublished_and_published_paths() -> None:
    client, _, generation = _seed(connection=_Connection())
    plain = _Raw("a")
    _add_delivery(client, generation, plain)
    assert await client.nack("q", ["a"]) == 1
    assert plain.nack_calls == [True]

    removed = _Raw("b")
    removed.nack_hook = lambda requeue: client._RabbitMQClient__pending.pop("b", None)  # type: ignore[attr-defined]
    _add_delivery(client, generation, removed)
    assert await client.nack("q", ["b"]) == 0

    failed = _Raw("c", nack_error=RuntimeError("nack failed"))
    _add_delivery(client, generation, failed)
    assert await client.nack("q", ["c"]) == 0
    assert "c" in client._RabbitMQClient__pending  # type: ignore[attr-defined]

    canceled = _Raw("d", nack_error=asyncio.CancelledError())
    _add_delivery(client, generation, canceled)
    with pytest.raises(asyncio.CancelledError):
        await client.nack("q", ["d"])
    assert "d" in client._RabbitMQClient__pending  # type: ignore[attr-defined]

    published = _Raw("e")
    _add_delivery(client, generation, published, published=True)
    assert await client.nack("q", ["e"]) == 1
    assert published.ack_calls == 1
    assert published.nack_calls == []

    published_removed = _Raw("f")
    published_removed.ack_hook = lambda: client._RabbitMQClient__pending.pop("f", None)  # type: ignore[attr-defined]
    _add_delivery(client, generation, published_removed, published=True)
    assert await client.nack("q", ["f"]) == 0
    assert published_removed.ack_calls == 1


@pytest.mark.asyncio
async def test_counted_settlement_skips_foreign_stale_and_publishing() -> None:
    client, guard, generation = _seed()
    old_generation = rmq_module._RMQGeneration(guard=guard, state="closing", seeded=True)
    published = _Raw("p")
    fresh = _Raw("f")
    published_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=published,
        connection_generation=old_generation,
        pending_generation=0,
        published=True,
    )
    fresh_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=fresh,
        connection_generation=old_generation,
        pending_generation=0,
    )
    assert (
        await client._RabbitMQClient__settle_counted_entries(  # type: ignore[attr-defined]
            "q",
            [("p", published_entry), ("f", fresh_entry)],
            expected_generation=generation,
        )
        == []
    )
    assert published.ack_calls == 0
    assert fresh.nack_calls == []

    stale = _Raw("s")
    stale_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=stale,
        connection_generation=generation,
        pending_generation=generation.pending_generation,
    )
    assert (
        await client._RabbitMQClient__settle_counted_entries(  # type: ignore[attr-defined]
            "q",
            [("s", stale_entry)],
            expected_generation=generation,
        )
        == []
    )

    publishing = _Raw("u")
    publishing_entry = _add_delivery(client, generation, publishing)
    publishing_entry.publishing = True
    assert (
        await client._RabbitMQClient__settle_counted_entries(  # type: ignore[attr-defined]
            "q",
            [("u", publishing_entry)],
            expected_generation=generation,
        )
        == []
    )
    assert publishing_entry.publishing is True


@pytest.mark.asyncio
async def test_counted_settlement_published_nonlive_and_drop_race() -> None:
    client, _, generation = _seed(connection=_Connection())
    missing_raw = _Raw("m")
    missing_entry = rmq_module._PendingDelivery(
        queue="q",
        raw=missing_raw,
        connection_generation=generation,
        pending_generation=generation.pending_generation,
        published=True,
    )
    removed = _Raw("r")
    removed.ack_hook = lambda: client._RabbitMQClient__pending.pop("r", None)  # type: ignore[attr-defined]
    removed_entry = _add_delivery(client, generation, removed, published=True)

    assert (
        await client._RabbitMQClient__settle_counted_entries(  # type: ignore[attr-defined]
            "q",
            [("m", missing_entry), ("r", removed_entry)],
            expected_generation=generation,
        )
        == []
    )
    assert missing_raw.ack_calls == 0
    assert removed.ack_calls == 1


@pytest.mark.asyncio
async def test_counted_settlement_callbacks_and_failure_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _, generation = _seed(connection=_Connection())
    first = _Raw("a")
    second = _Raw("b")
    first_entry = _add_delivery(client, generation, first)
    second_entry = _add_delivery(client, generation, second)

    async def failing_requeue(
        self: RabbitMQClient,
        queue: str,
        raws: list[Any],
        **kwargs: Any,
    ) -> list[bool]:
        del self, queue
        on_published = kwargs["on_published"]
        validate = kwargs["validate"]
        unknown = _Raw("unknown")
        on_published(unknown)
        assert await validate(unknown) is False
        on_published(raws[0])
        raise RuntimeError("republish exploded")

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__requeue_counted", failing_requeue)

    with pytest.raises(RuntimeError, match="republish exploded"):
        await client._RabbitMQClient__settle_counted_entries(  # type: ignore[attr-defined]
            "q",
            [("a", first_entry), ("b", second_entry)],
            expected_generation=generation,
        )

    assert first_entry.published is True
    assert first_entry.publishing is False
    assert second_entry.publishing is False
    assert set(client._RabbitMQClient__pending) == {"a", "b"}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_requeue_counted_uses_own_connection_without_qos_and_closed_channel() -> None:
    client, _, _ = _seed()
    client._RabbitMQClient__config = RabbitMQConfig(prefetch_count=0)  # type: ignore[attr-defined]
    connection = _ClosedChannelConnection()
    outcomes = await client._RabbitMQClient__requeue_counted(  # type: ignore[attr-defined]
        "q",
        [],
        connection=connection,
    )
    assert outcomes == []
    assert connection.channels[0].close_calls == 0


@pytest.mark.asyncio
async def test_nack_pending_on_close_skips_stale_and_acks_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _, generation = _seed()
    stale = _Raw("stale")
    _add_delivery(client, generation, stale)
    published = _Raw("pub")
    _add_delivery(client, generation, published, published=True)

    async def live(self: RabbitMQClient, message_id: str, entry: Any) -> bool:
        del self, entry
        return message_id != "stale"

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__delivery_still_live", live)
    await client._RabbitMQClient__nack_pending_on_close()  # type: ignore[attr-defined]

    assert "stale" in client._RabbitMQClient__pending  # type: ignore[attr-defined]
    assert "pub" not in client._RabbitMQClient__pending  # type: ignore[attr-defined]
    assert published.ack_calls == 1
    assert stale.ack_calls == 0


@pytest.mark.asyncio
async def test_close_counted_requeue_failure_is_logged_and_pending_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _, generation = _seed()
    client._RabbitMQClient__config = RabbitMQConfig(redelivery_counting=True)  # type: ignore[attr-defined]
    raw = _Raw("a")
    _add_delivery(client, generation, raw)

    async def fail(*args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise RuntimeError("counted close failed")

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__requeue_counted_on_close", fail)
    await client._RabbitMQClient__nack_pending_on_close()  # type: ignore[attr-defined]
    assert "a" in client._RabbitMQClient__pending  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_close_closes_nonactive_and_closed_pending_channels() -> None:
    client = RabbitMQClient()
    guard = _Guard()
    client._RabbitMQClient__guard = guard  # type: ignore[attr-defined]
    old_conn = _Connection()
    old_chan = _Channel()
    old_gen = rmq_module._RMQGeneration(
        guard=guard,
        state="closing",
        connection=old_conn,
        pending_channel=old_chan,
        seeded=True,
    )
    old_gen.bind(guard)
    new_conn = _Connection()
    new_chan = _Channel()
    new_gen = rmq_module._RMQGeneration(
        guard=guard,
        state="ready",
        connection=new_conn,
        pending_channel=new_chan,
        seeded=True,
    )
    new_gen.bind(guard)
    client._RabbitMQClient__generations = [old_gen, new_gen]  # type: ignore[attr-defined]
    client._RabbitMQClient__active = new_gen  # type: ignore[attr-defined]
    client._RabbitMQClient__connection = new_conn  # type: ignore[attr-defined]
    client._RabbitMQClient__pending_channel = new_chan  # type: ignore[attr-defined]
    client._RabbitMQClient__register_connection_handle(old_gen, old_conn)  # type: ignore[attr-defined]
    client._RabbitMQClient__register_connection_handle(new_gen, new_conn)  # type: ignore[attr-defined]

    await client.close()
    assert old_chan.close_calls == 1
    assert new_chan.close_calls == 1
    assert old_conn.close_calls == 1
    assert new_conn.close_calls == 1
    assert guard.forgotten == [old_gen, new_gen]

    closed_chan = _Channel(closed=True)
    client2, guard2, generation2 = _seed(pending_channel=closed_chan)
    await client2.close()
    assert generation2.state == "closed"
    assert guard2.forgotten == [generation2]


@pytest.mark.asyncio
async def test_close_cancelled_during_purge_and_failed_purge_retains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, guard, generation = _seed(pending_channel=_Channel())
    blocked = asyncio.Event()
    release = asyncio.Event()

    async def blocking_clear(self: RabbitMQClient) -> None:
        del self
        blocked.set()
        await release.wait()

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", blocking_clear)
    closing = asyncio.create_task(client.close())
    await blocked.wait()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert guard.forgotten == []

    release.set()
    for _ in range(50):
        await asyncio.sleep(0)
        if guard.forgotten:
            break
    assert guard.forgotten == [generation]

    failed_client, failed_guard, failed_generation = _seed(pending_channel=_Channel(closed=True))
    failed_raw = _Raw("a", nack_error=RuntimeError("nack failed"))
    _add_delivery(failed_client, failed_generation, failed_raw)

    async def failing_clear(self: RabbitMQClient) -> None:
        del self
        raise RuntimeError("purge failed")

    monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__clear_pending", failing_clear)
    await failed_client.close()
    assert failed_guard.forgotten == []
    assert "a" in failed_client._RabbitMQClient__pending  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_clear_pending_without_generation_context_clears_all() -> None:
    client, _, generation = _seed()
    _add_delivery(client, generation, _Raw("a"))
    await client._RabbitMQClient__clear_pending()  # type: ignore[attr-defined]
    assert client._RabbitMQClient__pending == {}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_close_cancelled_waiting_on_lease_propagates() -> None:
    gate = _GateChannelConnection()
    client, _guard, generation = _seed(connection=gate)
    opening = asyncio.create_task(client._RabbitMQClient__open_channel())  # type: ignore[attr-defined]
    await gate.channel_started.wait()
    closing = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    gate.channel_release.set()
    with pytest.raises(CoreException):
        await opening
    assert generation.state == "closing"
    await client.close()
