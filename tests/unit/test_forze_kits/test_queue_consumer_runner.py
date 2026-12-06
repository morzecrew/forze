"""Queue-consumer runner: every branch of the per-message decision ladder.

The mock queue is the primary backend: visibility-timeout redelivery, exact
``delivery_count``, and an inspectable ``dead_letters`` list make every ladder
outcome observable. Scripted port stubs cover the branches the mock cannot
fake (``delivery_count=None``, ack/nack failures).

``strict_tx=True`` everywhere: a failing handler must roll the inbox mark
back with its transaction, or retry semantics could not be exercised.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import suppress
from datetime import timedelta
from typing import Any
from uuid import uuid4

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import KeyringDepKey, wrap_encrypted_payload
from forze.application.contracts.envelope import HEADER_EVENT_ID
from forze.application.contracts.inbox import InboxDepKey, InboxSpec
from forze.application.contracts.queue import (
    QueueMessage,
    QueueQueryDepKey,
    QueueSpec,
)
from forze.application.contracts.resilience import ResilienceExecutorDepKey
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution import Deps, ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import StrKey
from forze.base.serialization import PydanticModelCodec
from forze_kits.integrations.consumer import ConsumerRunResult, QueueConsumer
from forze_kits.integrations.consumer.runner import _next_or_stop
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.adapters import MockQueueAdapter, MockState
from forze_mock.execution.module import (
    ConfigurableMockInbox,
    ConfigurableMockQueue,
    mock_strict_txmanager,
)
from tests.support.execution_context import context_from_deps, context_from_modules

# ----------------------- #


class _Payload(BaseModel):
    value: str


_CODEC = PydanticModelCodec(_Payload)
_QUEUE_SPEC = QueueSpec(name="jobs", codec=_CODEC)
_INBOX_SPEC = InboxSpec(name="events")

_IDLE = timedelta(milliseconds=250)
"""Finite idle timeout: ends the run once the queue stays quiet."""


# ....................... #


def _mock_harness() -> tuple[ExecutionContext, MockQueueAdapter[_Payload], MockState]:
    """Context on the full mock module + a same-state adapter handle for the test."""

    state = MockState()
    ctx = context_from_modules(MockDepsModule(state=state, strict_tx=True))
    # Same namespace ConfigurableMockQueue derives from the spec name.
    adapter = MockQueueAdapter[_Payload](state=state, namespace="jobs", codec=_CODEC)

    return ctx, adapter, state


# ....................... #


def _plain_ctx(
    *,
    state: MockState,
    queue_port: Any | None = None,
    resilience: Any | None = None,
    cipher: Any | None = None,
) -> ExecutionContext:
    """Minimal context: strict tx + mock inbox + a swappable queue query port."""

    module = MockDepsModule(state=state, strict_tx=True)
    deps: dict[Any, Any] = {
        MockStateDepKey: state,
        InboxDepKey: ConfigurableMockInbox(module=module),
        TransactionManagerDepKey: mock_strict_txmanager,
        QueueQueryDepKey: (
            (lambda _ctx, _spec: queue_port)
            if queue_port is not None
            else ConfigurableMockQueue(module=module)
        ),
    }

    if resilience is not None:
        deps[ResilienceExecutorDepKey] = resilience

    if cipher is not None:
        deps[KeyringDepKey] = cipher

    return context_from_deps(Deps.plain(deps))


# ....................... #


def _pending(state: MockState) -> dict[str, Any]:
    """In-flight (received, unacked) entries for the test queue."""

    return state.queue_pending.get("jobs", {}).get("jobs", {})


# ....................... #


async def _run(
    ctx: ExecutionContext,
    handler: Callable[[QueueMessage[_Payload]], Awaitable[None]],
    **overrides: Any,
) -> ConsumerRunResult:
    timeout = overrides.pop("timeout", _IDLE)
    config: dict[str, Any] = {
        "queue": "jobs",
        "queue_spec": _QUEUE_SPEC,
        "handler": handler,
        "inbox_spec": _INBOX_SPEC,
        "tx_route": "mock",
    }
    config.update(overrides)

    return await QueueConsumer(**config).run(ctx, timeout=timeout)


# ----------------------- #
# Stubs for branches the mock queue cannot fake


@attrs.define(slots=True, kw_only=True)
class _ScriptedQueue:
    """Query-port stub yielding a fixed script; records dispositions.

    ``fail_acks_for`` / ``fail_nacks_for`` make the *first* disposition call
    for those ids raise (ack/nack-failure resilience branches).
    """

    script: list[QueueMessage[Any]]
    acked: list[str] = attrs.field(factory=list)
    nacked: list[tuple[str, bool]] = attrs.field(factory=list)
    nack_counts: list[tuple[str, bool]] = attrs.field(factory=list)
    fail_acks_for: set[str] = attrs.field(factory=set)
    fail_nacks_for: set[str] = attrs.field(factory=set)

    async def consume(
        self,
        queue: str,
        *,
        timeout: timedelta | None = None,
    ) -> AsyncGenerator[QueueMessage[Any]]:
        del queue, timeout

        for message in self.script:
            yield message

    async def receive(
        self,
        queue: str,
        *,
        limit: int | None = None,
        timeout: timedelta | None = None,
    ) -> list[QueueMessage[Any]]:
        del queue, limit, timeout
        return []

    async def ack(self, queue: str, ids: Any) -> int:
        del queue

        for item_id in ids:
            if item_id in self.fail_acks_for:
                self.fail_acks_for.discard(item_id)
                raise RuntimeError("ack exploded")

        self.acked.extend(ids)
        return len(ids)

    async def nack(
        self, queue: str, ids: Any, *, requeue: bool = True, count: bool = True
    ) -> int:
        del queue

        for item_id in ids:
            if item_id in self.fail_nacks_for:
                self.fail_nacks_for.discard(item_id)
                raise RuntimeError("nack exploded")

        self.nacked.extend((item_id, requeue) for item_id in ids)
        self.nack_counts.extend((item_id, count) for item_id in ids)
        return len(ids)


@attrs.define(slots=True, kw_only=True)
class _LegacyScriptedQueue(_ScriptedQueue):
    """A third-party port written against the pre-``count`` nack signature.

    Passing ``count=`` to it is a ``TypeError`` — the disposition must still land.
    """

    async def nack(self, queue: str, ids: Any, *, requeue: bool = True) -> int:  # type: ignore[override]
        del queue

        self.nacked.extend((item_id, requeue) for item_id in ids)
        return len(ids)


# ....................... #


def _message(
    message_id: str,
    key: str,
    *,
    delivery_count: int | None = None,
) -> QueueMessage[_Payload]:
    return QueueMessage(
        queue="jobs",
        id=message_id,
        payload=_Payload(value=key),
        key=key,
        delivery_count=delivery_count,
    )


# ....................... #


@attrs.define(slots=True, kw_only=True)
class _FailingCipher:
    """Keyring stub whose decrypt always raises the configured error."""

    error: CoreException
    calls: int = 0

    async def decrypt(self, blob: bytes, *, aad: bytes = b"", tenant: Any = None) -> bytes:
        del blob, aad, tenant
        self.calls += 1
        raise self.error


# ....................... #


def _encrypted_message(
    message_id: str,
    *,
    delivery_count: int | None = 1,
) -> QueueMessage[Any]:
    """A message whose payload is a whole-envelope ciphertext wrapper."""

    return QueueMessage(
        queue="jobs",
        id=message_id,
        payload=wrap_encrypted_payload(base64.b64encode(b"sealed").decode("ascii")),
        headers={HEADER_EVENT_ID: str(uuid4())},
        delivery_count=delivery_count,
    )


# ....................... #


@attrs.define(slots=True)
class _CountingResilienceExecutor:
    """Executor double: records the policy/route and retries the call once."""

    policies_used: list[str] = attrs.field(factory=list)
    routes_used: list[str | None] = attrs.field(factory=list)

    async def run[T](
        self,
        fn: Callable[[], Awaitable[T]],
        *,
        policy: StrKey,
        route: StrKey | None = None,
        fallback: Callable[[BaseException], Awaitable[T]] | None = None,
    ) -> T:
        del fallback
        self.policies_used.append(str(policy))
        self.routes_used.append(None if route is None else str(route))

        try:
            return await fn()

        except Exception:
            return await fn()

    async def run_hedged[T](
        self,
        fn: Callable[[], Awaitable[T]],
        *,
        policy: StrKey,
        route: StrKey | None = None,
    ) -> T:
        del policy, route
        return await fn()


# ----------------------- #
# Happy path + duplicates


async def test_happy_path_processes_and_acks() -> None:
    ctx, q, state = _mock_harness()
    seen: list[str] = []

    async def handler(msg: QueueMessage[_Payload]) -> None:
        seen.append(msg.payload.value)

    await q.enqueue("jobs", _Payload(value="a"), key="evt-a")
    await q.enqueue("jobs", _Payload(value="b"), key="evt-b")

    result = await _run(ctx, handler)

    assert result == ConsumerRunResult(processed=2)
    assert sorted(seen) == ["a", "b"]
    # Acked: nothing in-flight, nothing receivable, nothing dead-lettered.
    assert _pending(state) == {}
    assert await q.receive("jobs") == []
    assert q.dead_letters("jobs") == []


# ....................... #


async def test_duplicate_redelivery_acked_without_handler_rerun() -> None:
    # At-least-once relay: the same event (same forze_event_id header, as the
    # relay stamps it) published as two broker messages.
    ctx, q, state = _mock_harness()
    calls: list[str] = []

    async def handler(msg: QueueMessage[_Payload]) -> None:
        calls.append(msg.id)

    event_headers = {HEADER_EVENT_ID: str(uuid4())}

    await q.enqueue("jobs", _Payload(value="x"), key="order-1", headers=event_headers)
    first = await _run(ctx, handler)

    await q.enqueue("jobs", _Payload(value="x"), key="order-1", headers=event_headers)
    second = await _run(ctx, handler)

    assert first == ConsumerRunResult(processed=1)
    assert second == ConsumerRunResult(duplicates=1)
    assert len(calls) == 1  # the handler never re-ran
    # The duplicate was ACKED — it left the queue instead of redelivering forever.
    assert _pending(state) == {}
    assert await q.receive("jobs") == []
    assert q.dead_letters("jobs") == []


# ----------------------- #
# Transient failures + parking


async def test_transient_failure_nacks_then_redelivery_succeeds() -> None:
    ctx, q, state = _mock_harness()
    deliveries: list[int | None] = []

    async def handler(msg: QueueMessage[_Payload]) -> None:
        deliveries.append(msg.delivery_count)

        if len(deliveries) == 1:
            raise RuntimeError("transient")

    await q.enqueue("jobs", _Payload(value="x"), key="evt-1")

    result = await _run(ctx, handler)

    # nack(requeue=True) -> immediate mock redelivery -> success on attempt 2.
    assert deliveries == [1, 2]
    assert result == ConsumerRunResult(processed=1, failed=1)
    assert _pending(state) == {}
    assert q.dead_letters("jobs") == []


# ....................... #


async def test_max_deliveries_parks_poison_without_running_handler() -> None:
    ctx, q, _state = _mock_harness()
    attempts = 0

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg
        nonlocal attempts
        attempts += 1
        raise RuntimeError("always fails")

    message_id = await q.enqueue("jobs", _Payload(value="poison"), key="evt-1")

    result = await _run(ctx, handler, max_deliveries=2)

    # Deliveries 1 and 2 ran the handler (and failed); delivery 3 exceeded
    # max_deliveries and was parked WITHOUT a handler attempt.
    assert attempts == 2
    assert result == ConsumerRunResult(failed=2, parked=1)
    assert [m.id for m in q.dead_letters("jobs")] == [message_id]
    assert await q.receive("jobs") == []


# ....................... #


async def test_delivery_at_max_deliveries_still_runs_handler() -> None:
    # Boundary: parking triggers strictly ABOVE max_deliveries, so the
    # handler gets exactly max_deliveries attempts.
    ctx, q, state = _mock_harness()
    deliveries: list[int | None] = []

    async def handler(msg: QueueMessage[_Payload]) -> None:
        deliveries.append(msg.delivery_count)

        if len(deliveries) == 1:
            raise RuntimeError("transient")

    await q.enqueue("jobs", _Payload(value="x"), key="evt-1")

    result = await _run(ctx, handler, max_deliveries=2)

    assert deliveries == [1, 2]  # delivery 2 == max_deliveries -> still ran
    assert result == ConsumerRunResult(processed=1, failed=1)
    assert _pending(state) == {}
    assert q.dead_letters("jobs") == []


# ....................... #


async def test_delivery_count_none_never_parks() -> None:
    # Backend cannot report a count -> parking must never trigger; every
    # failed delivery goes back with requeue=True (broker redrive is the net).
    message = _message("m-1", "evt-1", delivery_count=None)
    stub = _ScriptedQueue(script=[message, message, message])
    ctx = _plain_ctx(state=MockState(), queue_port=stub)
    attempts = 0

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg
        nonlocal attempts
        attempts += 1
        raise RuntimeError("always fails")

    result = await _run(ctx, handler, max_deliveries=1)

    assert attempts == 3  # never parked, despite max_deliveries=1
    assert result == ConsumerRunResult(failed=3)
    assert stub.nacked == [("m-1", True)] * 3
    assert stub.acked == []


async def test_warns_once_when_backend_cannot_report_delivery_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A poison ceiling is requested but the backend reports no count: parking can
    # never fire, so the consumer warns — exactly once per run, not per message.
    from forze_kits.integrations.consumer import runner as _runner

    warnings: list[str] = []

    class _Recorder:
        def warning(self, msg: str, *args: object, **_kw: object) -> None:
            warnings.append(msg % args if args else msg)

        def exception(self, *_a: object, **_kw: object) -> None: ...

    monkeypatch.setattr(_runner, "logger", _Recorder())

    message = _message("m-1", "evt-1", delivery_count=None)
    stub = _ScriptedQueue(script=[message, message, message])
    ctx = _plain_ctx(state=MockState(), queue_port=stub)

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg

    await _run(ctx, handler, max_deliveries=1)

    no_count = [w for w in warnings if "does not report a delivery count" in w]
    assert len(no_count) == 1  # warned once, not per message


# ----------------------- #
# Decrypt failure classification: transient requeues, tampering parks


async def test_transient_decrypt_failure_requeues_instead_of_parking() -> None:
    # A KMS blip on a cold data key surfaces from decrypt as a retryable-kind
    # error; the message must go back for redelivery, never be dropped as poison.
    cipher = _FailingCipher(error=exc.infrastructure("KMS unavailable"))
    stub = _ScriptedQueue(script=[_encrypted_message("m-1")])
    ctx = _plain_ctx(state=MockState(), queue_port=stub, cipher=cipher)

    async def handler(msg: QueueMessage[_Payload]) -> None:  # pragma: no cover
        del msg
        raise AssertionError("handler must not run on an undecrypted message")

    result = await _run(ctx, handler)

    assert cipher.calls == 1
    assert result == ConsumerRunResult(failed=1)
    assert stub.nacked == [("m-1", True)]  # requeued, not parked
    assert stub.acked == []


# ....................... #


async def test_tampered_decrypt_failure_still_parked_as_poison() -> None:
    # AEAD auth failure (tampering) is caller/data-caused — non-retryable kind:
    # redelivery can never fix it, so the message is parked.
    cipher = _FailingCipher(
        error=exc.validation(
            "AEAD authentication failed", code="core.crypto.aead_auth_failed"
        )
    )
    stub = _ScriptedQueue(script=[_encrypted_message("m-1")])
    ctx = _plain_ctx(state=MockState(), queue_port=stub, cipher=cipher)

    async def handler(msg: QueueMessage[_Payload]) -> None:  # pragma: no cover
        del msg
        raise AssertionError("handler must not run on a decrypt-poison message")

    result = await _run(ctx, handler)

    assert cipher.calls == 1
    assert result == ConsumerRunResult(parked=1)
    assert stub.nacked == [("m-1", False)]  # parked as poison
    assert stub.acked == []


# ....................... #


async def test_key_fault_decrypt_failure_requeues_uncounted_and_keeps_consuming() -> None:
    # A disabled / pending-deletion KMS key is an operator-actionable, *reversible*
    # fault surfacing as a configuration-kind decrypt failure. It must never take the
    # per-message poison branch (nack(requeue=False) would destroy the backlog at
    # consume speed — deleted outright on SQS FIFO without a retention queue), and on
    # a multi-key queue it must not stop the loop either: the affected messages are
    # requeued without counting toward max_deliveries and consumption continues.
    cipher = _FailingCipher(error=exc.configuration("AWS KMS key is disabled."))
    stub = _ScriptedQueue(script=[_encrypted_message("m-1"), _encrypted_message("m-2")])
    ctx = _plain_ctx(state=MockState(), queue_port=stub, cipher=cipher)

    async def handler(msg: QueueMessage[_Payload]) -> None:  # pragma: no cover
        del msg
        raise AssertionError("handler must not run on an undecrypted message")

    result = await _run(ctx, handler)

    assert cipher.calls == 2  # both messages attempted: the loop kept consuming
    assert result == ConsumerRunResult(failed=2)
    assert stub.nacked == [("m-1", True), ("m-2", True)]  # requeued, never parked
    assert stub.nack_counts == [("m-1", False), ("m-2", False)]  # outage never counts
    assert stub.acked == []


async def test_key_fault_streak_throttles_without_stopping_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An unbroken streak of configuration-kind decrypt failures means nothing on the
    # queue decrypts. The loop must NOT raise — a CONFIGURATION-kind crash is terminal
    # to the supervisor, which would stop the consumer for good over what may be one
    # tenant's key. Instead it keeps consuming with a pause per failure past the
    # ceiling, requeueing everything, and completes normally.
    from forze_kits.integrations.consumer import runner as runner_module

    monkeypatch.setattr(runner_module, "_CONFIG_FAULT_PAUSE_SECONDS", 0.01)

    ceiling = runner_module._CONFIG_FAULT_PAUSE_STREAK
    total = ceiling + 5
    cipher = _FailingCipher(error=exc.configuration("AWS KMS key is disabled."))
    stub = _ScriptedQueue(script=[_encrypted_message(f"m-{i}") for i in range(total)])
    ctx = _plain_ctx(state=MockState(), queue_port=stub, cipher=cipher)

    async def handler(msg: QueueMessage[_Payload]) -> None:  # pragma: no cover
        del msg
        raise AssertionError("handler must not run on an undecrypted message")

    result = await _run(ctx, handler)

    assert cipher.calls == total  # every message attempted: the run never stopped
    assert result == ConsumerRunResult(failed=total)
    assert len(stub.nacked) == total  # all requeued, none parked, none abandoned
    assert all(requeued for _, requeued in stub.nacked)
    assert all(not counted for _, counted in stub.nack_counts)
    assert stub.acked == []


async def test_config_fault_pause_ends_early_on_stop() -> None:
    # The throttle pause must not outlive a shutdown request: with the stop event set
    # mid-pause the wait returns True immediately, and without a stop it just sleeps.
    from forze_kits.integrations.consumer.runner import _pause_or_stop

    stop = asyncio.Event()

    async def fire() -> None:
        await asyncio.sleep(0.01)
        stop.set()

    task = asyncio.ensure_future(fire())
    assert await _pause_or_stop(stop, delay=30.0) is True  # returns in ~10ms, not 30s
    await task

    assert await _pause_or_stop(asyncio.Event(), delay=0.01) is False  # timed out
    assert await _pause_or_stop(None, delay=0.01) is False  # no stop wired


async def test_decrypt_success_resets_the_key_fault_streak() -> None:
    # Key-specific outage shape: failing and decryptable messages interleave (different
    # tenants' keys). Each success proves the fault is not deployment-wide, so the
    # streak resets and the run outlives any number of per-key failures.
    from forze_kits.integrations.consumer.runner import _CONFIG_FAULT_PAUSE_STREAK

    cipher = _FailingCipher(error=exc.configuration("AWS KMS key is disabled."))
    rounds = _CONFIG_FAULT_PAUSE_STREAK + 5
    script: list[QueueMessage[Any]] = []

    for i in range(rounds):
        script.append(_encrypted_message(f"enc-{i}"))
        script.append(_message(f"plain-{i}", f"evt-{i}", delivery_count=1))

    stub = _ScriptedQueue(script=script)
    ctx = _plain_ctx(state=MockState(), queue_port=stub, cipher=cipher)
    seen: list[str] = []

    async def handler(msg: QueueMessage[_Payload]) -> None:
        seen.append(msg.id)

    result = await _run(ctx, handler)

    assert result == ConsumerRunResult(processed=rounds, failed=rounds)  # never aborted
    assert len(seen) == rounds  # every plaintext message still processed
    assert all(requeued for _, requeued in stub.nacked)


async def test_missing_keyring_aborts_on_the_first_encrypted_message() -> None:
    # No keyring wired at all: *nothing* on the queue can decrypt, so the streak
    # heuristic is pointless churn — the loop aborts outright on the first envelope.
    stub = _ScriptedQueue(script=[_encrypted_message("m-1"), _encrypted_message("m-2")])
    ctx = _plain_ctx(state=MockState(), queue_port=stub)  # cipher deliberately absent

    async def handler(msg: QueueMessage[_Payload]) -> None:  # pragma: no cover
        del msg
        raise AssertionError("handler must not run on an undecrypted message")

    with pytest.raises(CoreException) as excinfo:
        await _run(ctx, handler)

    assert excinfo.value.kind is ExceptionKind.CONFIGURATION
    assert stub.nacked == []  # aborted immediately: no disposition at all
    assert stub.acked == []


# ----------------------- #
# Draining: a shutdown artifact is requeued without counting, and stops the loop


async def test_draining_refusal_requeues_without_counting_and_stops() -> None:
    # The drain gate closing mid-message (UNAVAILABLE/code="draining") is not a handler
    # defect: the message must requeue with count=False (so a rolling deploy never drives
    # it to max_deliveries and parks it as poison), and the loop must stop — the gate is
    # one-way, so a following message would only be refused again.
    stub = _ScriptedQueue(
        script=[
            _message("m-1", "evt-1", delivery_count=1),
            _message("m-2", "evt-2", delivery_count=1),
        ]
    )
    ctx = _plain_ctx(state=MockState(), queue_port=stub)
    seen: list[str] = []

    async def handler(msg: QueueMessage[_Payload]) -> None:
        seen.append(msg.id)
        raise exc.unavailable("Runtime scope is draining", code="draining")

    result = await _run(ctx, handler)

    assert seen == ["m-1"]  # loop stopped; m-2 never pulled
    assert result == ConsumerRunResult()  # not processed, not failed, not parked
    assert stub.nacked == [("m-1", True)]  # requeued for redelivery
    assert stub.nack_counts == [("m-1", False)]  # but NOT counted toward the ceiling
    assert stub.acked == []


async def test_legacy_port_without_count_still_receives_the_disposition() -> None:
    # A port predating nack(count=…) must not silently lose dispositions: the ordinary
    # path never passes the keyword, and the draining path falls back to a plain nack.
    stub = _LegacyScriptedQueue(script=[_message("m-1", "evt-1", delivery_count=1)])
    ctx = _plain_ctx(state=MockState(), queue_port=stub)

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg
        raise RuntimeError("transient")

    assert await _run(ctx, handler) == ConsumerRunResult(failed=1)
    assert stub.nacked == [("m-1", True)]  # requeued, not dropped on the floor


async def test_legacy_port_without_count_still_requeues_while_draining() -> None:
    stub = _LegacyScriptedQueue(script=[_message("m-1", "evt-1", delivery_count=1)])
    ctx = _plain_ctx(state=MockState(), queue_port=stub)

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg
        raise exc.unavailable("Runtime scope is draining", code="draining")

    assert await _run(ctx, handler) == ConsumerRunResult()
    # Fell back to a plain nack: the message still goes back for redelivery.
    assert stub.nacked == [("m-1", True)]


async def test_non_draining_core_exception_is_a_transient_failure() -> None:
    # A CoreException that is *not* draining stays on the ordinary transient path:
    # counted requeue, loop continues.
    stub = _ScriptedQueue(script=[_message("m-1", "evt-1", delivery_count=1)])
    ctx = _plain_ctx(state=MockState(), queue_port=stub)

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg
        raise exc.infrastructure("downstream down", code="dep_unavailable")

    result = await _run(ctx, handler)

    assert result == ConsumerRunResult(failed=1)
    assert stub.nacked == [("m-1", True)]
    assert stub.nack_counts == [("m-1", True)]  # counted, unlike draining


# ----------------------- #
# Disposition failures never kill the loop


async def test_ack_failure_is_logged_and_loop_continues() -> None:
    stub = _ScriptedQueue(
        script=[
            _message("m-1", "evt-1", delivery_count=1),
            _message("m-2", "evt-2", delivery_count=1),
        ],
        fail_acks_for={"m-1"},
    )
    ctx = _plain_ctx(state=MockState(), queue_port=stub)
    seen: list[str] = []

    async def handler(msg: QueueMessage[_Payload]) -> None:
        seen.append(msg.id)

    result = await _run(ctx, handler)

    # Both processed; the failed ack neither killed the loop nor changed counts
    # (broker redelivery + inbox dedup cover the unacked message).
    assert seen == ["m-1", "m-2"]
    assert result == ConsumerRunResult(processed=2)
    assert stub.acked == ["m-2"]


# ....................... #


async def test_nack_failure_is_logged_and_loop_continues() -> None:
    stub = _ScriptedQueue(
        script=[
            _message("m-1", "evt-1", delivery_count=1),
            _message("m-2", "evt-2", delivery_count=1),
        ],
        fail_nacks_for={"m-1"},
    )
    ctx = _plain_ctx(state=MockState(), queue_port=stub)

    async def handler(msg: QueueMessage[_Payload]) -> None:
        if msg.id == "m-1":
            raise RuntimeError("transient")

    result = await _run(ctx, handler)

    assert result == ConsumerRunResult(processed=1, failed=1)
    assert stub.acked == ["m-2"]
    assert stub.nacked == []  # the one nack attempt exploded; loop went on


# ----------------------- #
# Resilience policy wrapping


async def test_retry_policy_wraps_process_step_before_nack() -> None:
    state = MockState()
    executor = _CountingResilienceExecutor()
    ctx = _plain_ctx(state=state, resilience=executor)
    q = MockQueueAdapter[_Payload](state=state, namespace="jobs", codec=_CODEC)

    attempts = 0

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg
        nonlocal attempts
        attempts += 1

        if attempts == 1:
            raise RuntimeError("transient")

    await q.enqueue("jobs", _Payload(value="x"), key="evt-1")

    result = await _run(ctx, handler, retry_policy="consumer-retry")

    # The named policy wrapped the process step; the in-process retry
    # succeeded, so the message never went back to the broker.
    assert executor.policies_used == ["consumer-retry"]
    assert executor.routes_used == ["jobs"]
    assert attempts == 2  # first attempt's inbox mark rolled back with its tx
    assert result == ConsumerRunResult(processed=1)
    assert _pending(state) == {}
    assert q.dead_letters("jobs") == []


# ....................... #


async def test_without_retry_policy_resilience_is_not_touched() -> None:
    state = MockState()
    executor = _CountingResilienceExecutor()
    ctx = _plain_ctx(state=state, resilience=executor)
    q = MockQueueAdapter[_Payload](state=state, namespace="jobs", codec=_CODEC)

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg

    await q.enqueue("jobs", _Payload(value="x"), key="evt-1")

    result = await _run(ctx, handler)

    assert result == ConsumerRunResult(processed=1)
    assert executor.policies_used == []


# ....................... #


async def test_retry_policy_without_registered_executor_fails_fast() -> None:
    # The executor resolves BEFORE consuming starts: misconfiguration cannot
    # surface mid-stream.
    stub = _ScriptedQueue(script=[_message("m-1", "evt-1", delivery_count=1)])
    ctx = _plain_ctx(state=MockState(), queue_port=stub)

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg

    with pytest.raises(CoreException):
        await _run(ctx, handler, retry_policy="consumer-retry")

    assert stub.acked == [] and stub.nacked == []


# ----------------------- #
# Validation, cancellation, stats


async def test_max_deliveries_below_one_rejected() -> None:
    ctx, _q, _state = _mock_harness()

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg

    with pytest.raises(CoreException, match="max_deliveries"):
        await _run(ctx, handler, max_deliveries=0)


# ....................... #


async def test_cancellation_propagates_cleanly() -> None:
    ctx, q, _state = _mock_harness()
    handled = asyncio.Event()

    async def handler(msg: QueueMessage[_Payload]) -> None:
        del msg
        handled.set()

    await q.enqueue("jobs", _Payload(value="x"), key="evt-1")

    task = asyncio.create_task(_run(ctx, handler, timeout=None))  # forever
    await asyncio.wait_for(handled.wait(), timeout=2.0)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert task.cancelled()


# ....................... #


async def test_stats_across_mixed_outcomes_in_one_run() -> None:
    ctx, q, state = _mock_harness()
    failed_once = False

    async def handler(msg: QueueMessage[_Payload]) -> None:
        nonlocal failed_once

        if msg.key == "evt-flaky" and not failed_once:
            failed_once = True
            raise RuntimeError("transient")

    ok_headers = {HEADER_EVENT_ID: str(uuid4())}

    await q.enqueue("jobs", _Payload(value="ok"), key="evt-ok", headers=ok_headers)
    await q.enqueue(  # duplicate publish: same event id, new broker message
        "jobs", _Payload(value="ok"), key="evt-ok", headers=ok_headers
    )
    await q.enqueue("jobs", _Payload(value="flaky"), key="evt-flaky")

    result = await _run(ctx, handler)

    assert result == ConsumerRunResult(processed=2, duplicates=1, failed=1)
    assert _pending(state) == {}
    assert q.dead_letters("jobs") == []


# ....................... #


class TestNextOrStopCleansUpOnCancellation:
    """``_next_or_stop`` races a fetch against the stop signal — and must settle both, always.

    Including when its *own* task is cancelled inside the ``wait``. That is a live path: a loop
    that overruns its shutdown grace really is cancelled. A ``pull`` left in flight is not just a
    leaked future — it is an unfinished ``__anext__`` on the broker's generator, and an async
    generator cannot be aclosed while one of its ``__anext__`` calls is still running, so the
    consumer's own cleanup would raise on the way out.
    """

    async def test_an_outer_cancel_leaves_no_pull_in_flight(self) -> None:
        started = asyncio.Event()
        closed = False

        async def messages() -> AsyncIterator[Any]:
            nonlocal closed

            try:
                started.set()
                await asyncio.sleep(30)  # parked in the broker, as an idle consumer is
                yield None  # pragma: no cover - never reached

            finally:
                closed = True

        stream = messages()
        stop = asyncio.Event()  # never set: the fetch is what is pending when we cancel

        task = asyncio.create_task(_next_or_stop(stream, stop))
        await asyncio.wait_for(started.wait(), timeout=1.0)

        task.cancel()

        with suppress(asyncio.CancelledError):
            await task

        # The generator must now be closable: nothing of ours is still inside it.
        await stream.aclose()

        assert closed is True

    async def test_a_stop_settles_the_abandoned_fetch(self) -> None:
        started = asyncio.Event()

        async def messages() -> AsyncIterator[Any]:
            started.set()
            await asyncio.sleep(30)
            yield None  # pragma: no cover - never reached

        stream = messages()
        stop = asyncio.Event()

        task = asyncio.create_task(_next_or_stop(stream, stop))
        await asyncio.wait_for(started.wait(), timeout=1.0)

        stop.set()

        assert await asyncio.wait_for(task, timeout=1.0) is None

        await stream.aclose()  # would raise if the pull were still running
