"""The raw-WebSocket realtime transport — replay, acks, live leg, duplex commands.

# covers: forze_fastapi.realtime.ws (attach_realtime_ws_route: handshake refusals,
#         replay + Last-Event-ID, ack/reauth frames, cmd dispatch + error acks,
#         in-flight and frame-size limits, presence, attach validation)

Driven end-to-end through Starlette's duplex websocket TestClient against the real
route — the same envelope as SSE/Socket.IO with the event name in-band, refusals as
policy closes carrying the client-safe summary, and command dispatch through the
same frozen-registry discipline as HTTP.
"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import UTC, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi import APIRouter, FastAPI
from pydantic import BaseModel
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from forze.application.contracts.authn import AuthnIdentity, ClientIdentity
from forze.application.contracts.crypto import (
    SecurityFloorDepKey,
    SecurityFloorRecord,
    SecurityFloorState,
)
from forze.application.contracts.realtime import Audience, RealtimeSignal
from forze.application.contracts.tenancy import TenantResolverDepKey
from forze.application.execution import Deps, ExecutionContext
from forze.application.execution.operations import OperationRegistry
from forze.application.integrations.realtime import (
    InMemoryMailboxCursors,
    InMemoryRealtimeMailbox,
    RealtimeCommandRoute,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import HlcTimestamp, utcnow
from forze_fastapi.realtime import (
    RealtimeSseHub,
    WsConnect,
    WsConnection,
    attach_realtime_ws_route,
)
from forze_mock import MockDepsModule, MockState
from tests.support.execution_context import context_from_deps
from tests.support.security_floor import advance_floor_clock, epoch_grant, floor_record

# ----------------------- #

_PRINCIPAL = uuid4()


class _CreateNote(BaseModel):
    text: str


class _NoteAck(BaseModel):
    note_id: str


async def _create_note(args: _CreateNote) -> _NoteAck:
    if args.text == "boom":
        raise exc.precondition("Note text is cursed", code="note_cursed")

    if args.text == "uuid-details":
        # the idiomatic shape: details carrying live objects (UUIDs) rather than JSON
        raise exc.validation("Order not payable", code="note_order", details={"order_id": uuid4()})

    return _NoteAck(note_id=f"note:{args.text}")


async def _note_when(_args: _CreateNote) -> Any:
    from datetime import datetime

    # an untyped ack (ack_type=None) passes through parse_ack verbatim — a datetime
    # here is exactly the non-JSON value the serialization guard must contain
    return {"at": datetime(2026, 1, 1, tzinfo=UTC)}


def _registry() -> Any:
    return (
        OperationRegistry()
        .set_handler("note.create", lambda _ctx: _create_note)
        .set_handler("note.when", lambda _ctx: _note_when)
        .freeze()
    )


_COMMANDS = (
    RealtimeCommandRoute[Any, Any](
        event="note.create",
        operation="note.create",
        payload_type=_CreateNote,
        ack_type=_NoteAck,
    ),
    RealtimeCommandRoute[Any, Any](
        event="note.when",
        operation="note.when",
        payload_type=_CreateNote,  # untyped ack: no ack_type
    ),
)


async def _resolver(connect: WsConnect) -> WsConnection | None:
    # connect: token from the upgrade query · reauth: token from the frame's auth payload
    auth = connect.auth or {}
    token = auth.get("token") or connect.websocket.query_params.get("token")

    if token == "anon":
        return None

    if token == "bad":
        raise exc.authentication("Bad realtime token")

    if token == "other":
        return WsConnection(authn=AuthnIdentity(principal_id=uuid4()))

    if token == "delegated":
        # An agent acting for the principal: same subject, with an actor attached.
        return WsConnection(
            authn=AuthnIdentity(principal_id=_PRINCIPAL, actor=AuthnIdentity(principal_id=uuid4()))
        )

    if token == "expired":
        from datetime import timedelta

        from forze.base.primitives import utcnow

        return WsConnection(
            authn=AuthnIdentity(principal_id=_PRINCIPAL),
            expires_at=utcnow() - timedelta(seconds=1),
        )

    if token == "expiring-soon":
        from datetime import timedelta

        from forze.base.primitives import utcnow

        return WsConnection(
            authn=AuthnIdentity(principal_id=_PRINCIPAL),
            expires_at=utcnow() + timedelta(milliseconds=300),
        )

    if token == "expiring-later":
        from datetime import timedelta

        from forze.base.primitives import utcnow

        return WsConnection(
            authn=AuthnIdentity(principal_id=_PRINCIPAL),
            expires_at=utcnow() + timedelta(seconds=1),
        )

    device = auth.get("device_id") or connect.websocket.query_params.get("device_id")

    return WsConnection(
        authn=AuthnIdentity(principal_id=_PRINCIPAL),
        client=ClientIdentity(device_id=device) if device else None,
    )


async def _allow_all(
    _ctx: ExecutionContext, _principal: str, _tenant: UUID | None, requested: frozenset[str]
) -> frozenset[str]:
    return requested


def _build(
    *,
    mailbox: InMemoryRealtimeMailbox | None = None,
    hub: RealtimeSseHub | None = None,
    presence: Any = None,
    with_commands: bool = False,
    resolve: Any = _resolver,
    extra: tuple[Deps, ...] = (),
    **attach_kwargs: Any,
) -> tuple[TestClient, InMemoryRealtimeMailbox]:
    ctx = context_from_deps(MockDepsModule(state=MockState())(), *extra)
    mailbox = mailbox if mailbox is not None else InMemoryRealtimeMailbox()
    router = APIRouter()
    attach_kwargs.setdefault("cursors_factory", lambda _ctx: InMemoryMailboxCursors())
    attach_kwargs.setdefault("authorize_topics", _allow_all)
    attach_realtime_ws_route(
        router,
        ctx_dep=lambda: ctx,
        resolve=resolve,
        mailbox_factory=lambda _ctx: mailbox,
        hub=hub,
        presence=presence,
        registry=_registry() if with_commands else None,
        commands=_COMMANDS if with_commands else None,
        **attach_kwargs,
    )

    app = FastAPI()
    app.include_router(router)

    if hub is not None:
        # a loop-side publish trigger: the test thread must not touch the app
        # loop's asyncio primitives directly
        @app.post("/publish")
        async def publish(body: dict[str, Any]) -> dict[str, bool]:  # pyright: ignore[reportUnusedFunction]
            hub.publish(
                RealtimeSignal.of(Audience.principal(str(_PRINCIPAL)), "e", body["payload"]),
                None,
                event_id=body.get("event_id"),
            )
            return {"ok": True}

    return TestClient(app), mailbox


def _hlc(ms: int) -> HlcTimestamp:
    return HlcTimestamp(physical_ms=ms, logical=0)


async def _seed(mailbox: InMemoryRealtimeMailbox, count: int = 3) -> list[str]:
    ids = [str(UUID(int=i + 1)) for i in range(count)]

    for i, event_id in enumerate(ids):
        await mailbox.store(
            principal=str(_PRINCIPAL),
            event_id=event_id,
            hlc=_hlc(i + 1),
            signal=RealtimeSignal.of(Audience.principal(str(_PRINCIPAL)), "e", {"n": i}),
        )

    return ids


# ----------------------- #


class _CloseLockGate:
    """Holds the first send-lock acquisition after :meth:`arm` until released, so a
    test can script a reauth landing and acking while a close waits for the send path."""

    def __init__(self) -> None:
        import threading

        self.armed = False
        self.gated = False
        self.guard_acquired = False
        self.entered = threading.Event()
        self.guard_released = threading.Event()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.release: asyncio.Event | None = None

    def arm(self) -> None:
        self.armed = True

    def release_guard(self) -> None:
        loop, release = self.loop, self.release

        assert loop is not None and release is not None

        loop.call_soon_threadsafe(release.set)


class _GatedLock:
    def __init__(self, inner: asyncio.Lock, gate: _CloseLockGate) -> None:
        self._inner = inner
        self._gate = gate

    async def acquire(self) -> bool:
        if self._gate.armed and not self._gate.gated:
            self._gate.gated = True
            self._gate.loop = asyncio.get_running_loop()
            self._gate.release = asyncio.Event()
            self._gate.entered.set()
            await self._gate.release.wait()
            await self._inner.acquire()
            self._gate.guard_acquired = True

            return True

        return await self._inner.acquire()

    def release(self) -> None:
        self._inner.release()

        if self._gate.guard_acquired:
            self._gate.guard_released.set()

    async def __aenter__(self) -> "_GatedLock":
        await self.acquire()

        return self

    async def __aexit__(self, *exc: object) -> None:
        self.release()


class _AsyncioProxy:
    """``ws_module.asyncio`` with ``Lock`` wrapped by the test gate; everything else real."""

    def __init__(self, gate: _CloseLockGate) -> None:
        self._gate = gate

    def Lock(self) -> Any:
        return _GatedLock(asyncio.Lock(), self._gate)

    def __getattr__(self, name: str) -> Any:
        return getattr(asyncio, name)


# ----------------------- #


class TestHandshake:
    def test_anonymous_is_refused_with_policy_close(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws?token=anon") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1008
        assert "authenticated principal" in str(caught.value.reason)

    def test_resolver_refusal_carries_the_client_safe_summary(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws?token=bad") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1008
        assert "Bad realtime token" in str(caught.value.reason)

    def test_a_delegated_identity_is_refused(self) -> None:
        # A connection joins the subject's own room and mailbox: an agent acting for the
        # subject would receive everything addressed to it and could move its cursors.
        # Seeded, so an accepted connection answers with the subject's replay at once.
        mailbox = InMemoryRealtimeMailbox()
        asyncio.run(_seed(mailbox))
        client, _ = _build(mailbox=mailbox)

        with client.websocket_connect("/realtime/ws?token=delegated") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1008
        assert "delegated" in str(caught.value.reason)

    def test_the_topic_authorizer_sees_the_connection_identity(self) -> None:
        # As on SSE, where the request carries it: the app's decision can read who asks.
        seen: list[Any] = []

        async def _recording(
            ctx: ExecutionContext, _principal: str, _tenant: UUID | None, requested: frozenset[str]
        ) -> frozenset[str]:
            seen.append(ctx.inv_ctx.get_authn())
            return requested

        client, _ = _build(authorize_topics=_recording)

        with client.websocket_connect("/realtime/ws?topics=t1") as ws:
            ws.send_json({"type": "realtime.reauth", "cid": "x", "auth": {"token": "fresh"}})
            ws.receive_json()

        assert [identity.principal_id for identity in seen] == [_PRINCIPAL]

    def test_unsupported_protocol_is_refused(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws?protocol=2") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1008
        assert "Unsupported realtime protocol" in str(caught.value.reason)


class TestReplayAndAck:
    def test_replay_then_ack_then_resume(self) -> None:
        mailbox = InMemoryRealtimeMailbox()
        client, _ = _build(mailbox=mailbox)
        import asyncio

        ids = asyncio.run(_seed(mailbox))

        with client.websocket_connect("/realtime/ws?device_id=d1") as ws:
            frames = [ws.receive_json() for _ in range(3)]
            assert [f["id"] for f in frames] == ids
            assert frames[0] == {"event": "e", "id": ids[0], "data": {"n": 0}}

            ws.send_json({"type": "realtime.ack", "up_to": ids[1]})

        # the ack advanced d1's cursor: a reconnect replays only the tail
        with client.websocket_connect("/realtime/ws?device_id=d1") as ws:
            assert ws.receive_json()["id"] == ids[2]

    def test_deviceless_ack_cursor_is_stable_across_reconnects(self) -> None:
        # SSE parity: a client with no device/session identity keys its cursor by
        # the stable ``ws:{principal}`` fallback — never the random per-connection
        # member key, which would mint a fresh cursor (and a full replay) every
        # reconnect.
        import asyncio

        from forze.application.integrations.realtime import InMemoryMailboxCursors

        mailbox = InMemoryRealtimeMailbox()
        cursors = InMemoryMailboxCursors()
        client, _ = _build(mailbox=mailbox, cursors_factory=lambda _ctx: cursors)

        ids = asyncio.run(_seed(mailbox))

        with client.websocket_connect("/realtime/ws") as ws:  # no device_id
            frames = [ws.receive_json() for _ in range(3)]
            assert [f["id"] for f in frames] == ids
            ws.send_json({"type": "realtime.ack", "up_to": ids[1]})

        stable_key = f"ws:{_PRINCIPAL}"
        assert (
            str(_PRINCIPAL),
            stable_key,
        ) in cursors._cursors  # pyright: ignore[reportPrivateUsage]

        # A reconnect resumes from the persisted cursor instead of replaying all.
        with client.websocket_connect("/realtime/ws") as ws:
            assert ws.receive_json()["id"] == ids[2]

    def test_malformed_acks_error_instead_of_silently_dropping(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            for bad_up_to in (None, "", 7, {"id": "x"}, ["x"]):
                ws.send_json({"type": "realtime.ack", "up_to": bad_up_to})
                frame = ws.receive_json()
                assert frame["type"] == "error"
                assert frame["error"]["code"] == "realtime_invalid_frame"

    def test_ack_follows_a_reauth_rotated_client_identity(self) -> None:
        import asyncio

        mailbox = InMemoryRealtimeMailbox()
        cursors = InMemoryMailboxCursors()
        ids = asyncio.run(_seed(mailbox, count=2))

        ctx = context_from_deps(MockDepsModule(state=MockState())())
        router = APIRouter()
        attach_realtime_ws_route(
            router,
            ctx_dep=lambda: ctx,
            resolve=_resolver,
            mailbox_factory=lambda _ctx: mailbox,
            cursors_factory=lambda _ctx: cursors,
        )
        app = FastAPI()
        app.include_router(router)
        client = TestClient(app)

        with client.websocket_connect("/realtime/ws?device_id=d1") as ws:
            assert [ws.receive_json()["id"] for _ in range(2)] == ids

            # rotate the client identity in place, then ack — the cursor must
            # belong to the refreshed device, not the connect-time closure
            ws.send_json({"type": "realtime.reauth", "cid": "r", "auth": {"device_id": "d2"}})
            assert ws.receive_json()["data"] == {"ok": True}
            ws.send_json({"type": "realtime.ack", "up_to": ids[0]})

        async def _positions() -> tuple[Any, Any]:
            return (
                await cursors.get(principal=str(_PRINCIPAL), client_key="d2"),
                await cursors.get(principal=str(_PRINCIPAL), client_key="d1"),
            )

        d2_cursor, d1_cursor = asyncio.run(_positions())
        assert d2_cursor is not None  # the ack landed on the refreshed identity...
        assert d1_cursor is None  # ...never on the connect-time device

    def test_failing_ack_store_costs_one_error_frame_not_the_connection(self) -> None:
        class _FlakyMailbox(InMemoryRealtimeMailbox):
            async def position_of(self, *, principal: str, event_id: str) -> Any:
                raise RuntimeError("cursor store down")

        client, _ = _build(mailbox=_FlakyMailbox())

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "realtime.ack", "up_to": "evt-1"})
            frame = ws.receive_json()
            assert frame["type"] == "error"
            assert frame["error"]["kind"] == "internal"  # masked server-side failure

            # the connection survived — the next frame is still served
            ws.send_json({"type": "mystery"})
            assert ws.receive_json()["error"]["code"] == "realtime_invalid_frame"

    def test_last_event_id_query_param_resumes(self) -> None:
        mailbox = InMemoryRealtimeMailbox()
        client, _ = _build(mailbox=mailbox)
        import asyncio

        ids = asyncio.run(_seed(mailbox))

        with client.websocket_connect(f"/realtime/ws?last_event_id={ids[0]}") as ws:
            assert [ws.receive_json()["id"] for _ in range(2)] == ids[1:]

    def test_last_event_id_inside_an_equal_hlc_run_resumes_the_siblings(self) -> None:
        # A socket torn mid-run: the resumed id shares its HLC with undelivered
        # siblings. A strict-greater resume from that HLC would skip them on every
        # reconnect; the id-anchored resume replays the run and drops only the
        # covered prefix and the resumed id itself.
        mailbox = InMemoryRealtimeMailbox()
        client, _ = _build(mailbox=mailbox)
        import asyncio

        async def _seed_run() -> None:
            signal = RealtimeSignal.of(Audience.principal(str(_PRINCIPAL)), "e", {})
            await mailbox.store(
                principal=str(_PRINCIPAL), event_id="e1", hlc=_hlc(1), signal=signal
            )

            for sibling in ("s1", "s2", "s3"):  # one shared position, distinct entries
                await mailbox.store(
                    principal=str(_PRINCIPAL), event_id=sibling, hlc=_hlc(2), signal=signal
                )

        asyncio.run(_seed_run())

        with client.websocket_connect("/realtime/ws?last_event_id=s1") as ws:
            assert [ws.receive_json()["id"] for _ in range(2)] == ["s2", "s3"]

    def test_unconfirmed_drain_closes_instead_of_entering_live(self) -> None:
        # The replay window cuts inside an equal-HLC run at least ``cap`` long, so
        # the drain cannot be confirmed: entering the live tail would skip the
        # undelivered sibling, and a later ack would let the trim hard-delete it.
        # The socket closes with the reconnect code instead — ``last_event_id``
        # resumes precisely.
        from contextlib import aclosing

        from forze_fastapi.realtime.ws import WS_RECONNECT_CLOSE

        inner = InMemoryRealtimeMailbox()

        class _CapTruncatedMailbox:
            cap = 2  # the replay window always ends inside the s1..s3 run

            async def replay_since(self, *, principal: str, since: Any) -> Any:
                delivered = 0

                async with aclosing(
                    inner.replay_since(principal=principal, since=since)
                ) as entries:
                    async for entry in entries:
                        if delivered >= self.cap:
                            return

                        delivered += 1
                        yield entry

            def __getattr__(self, name: str) -> Any:
                return getattr(inner, name)

        hub = RealtimeSseHub()
        hub.ready.set()
        client, _ = _build(mailbox=_CapTruncatedMailbox(), hub=hub)  # type: ignore[arg-type]
        import asyncio

        async def _seed_run() -> None:
            signal = RealtimeSignal.of(Audience.principal(str(_PRINCIPAL)), "e", {})
            await inner.store(principal=str(_PRINCIPAL), event_id="e1", hlc=_hlc(1), signal=signal)

            for sibling in ("s1", "s2", "s3"):
                await inner.store(
                    principal=str(_PRINCIPAL), event_id=sibling, hlc=_hlc(2), signal=signal
                )

        asyncio.run(_seed_run())

        with client.websocket_connect("/realtime/ws") as ws:
            assert [ws.receive_json()["id"] for _ in range(3)] == ["e1", "s1", "s2"]

            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

            assert caught.value.code == WS_RECONNECT_CLOSE


class TestLiveLeg:
    def test_live_signals_flow_after_replay(self) -> None:
        hub = RealtimeSseHub()
        mailbox = InMemoryRealtimeMailbox()
        client, _ = _build(mailbox=mailbox, hub=hub)
        import asyncio

        ids = asyncio.run(_seed(mailbox, count=1))

        with client.websocket_connect("/realtime/ws") as ws:
            assert ws.receive_json()["id"] == ids[0]  # replay first

            client.post("/publish", json={"payload": {"n": 7}, "event_id": "evt-7"})
            live = ws.receive_json()
            assert live == {"event": "e", "id": "evt-7", "data": {"n": 7}}


class TestCommands:
    def test_dispatch_acks_with_the_typed_result(self) -> None:
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json(
                {"type": "cmd", "event": "note.create", "cid": "c1", "payload": {"text": "hi"}}
            )
            ack = ws.receive_json()

        assert ack == {"type": "ack", "cid": "c1", "data": {"note_id": "note:hi"}}

    def test_handler_core_exception_becomes_an_error_ack(self) -> None:
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json(
                {"type": "cmd", "event": "note.create", "cid": "c2", "payload": {"text": "boom"}}
            )
            ack = ws.receive_json()

        assert ack["type"] == "ack" and ack["cid"] == "c2"
        assert ack["error"]["code"] == "note_cursed"
        assert ack["error"]["kind"] == "precondition"

    def test_non_json_error_details_cost_one_ack_never_the_socket(self) -> None:
        # exc.validation(details={"order_id": UUID}) — the idiomatic handler shape.
        # Unhandled, the error frame's json.dumps raised a TypeError that matched
        # neither except* clause and unwound the task group, cancelling every
        # in-flight command on the socket. It must render (coerced) and the
        # connection must keep serving.
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json(
                {
                    "type": "cmd",
                    "event": "note.create",
                    "cid": "c-uuid",
                    "payload": {"text": "uuid-details"},
                }
            )
            ack = ws.receive_json()

            assert ack["type"] == "ack" and ack["cid"] == "c-uuid"
            assert ack["error"]["code"] == "note_order"
            # the UUID rendered as its string form, not a teardown
            assert isinstance(ack["error"]["context"]["order_id"], str)

            # the connection survived — the next command is still served
            ws.send_json(
                {"type": "cmd", "event": "note.create", "cid": "c-next", "payload": {"text": "ok"}}
            )
            assert ws.receive_json() == {
                "type": "ack",
                "cid": "c-next",
                "data": {"note_id": "note:ok"},
            }

    def test_invalid_payload_is_a_sanitized_validation_ack(self) -> None:
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "cmd", "event": "note.create", "cid": "c3", "payload": {}})
            ack = ws.receive_json()

        assert ack["error"]["code"] == "realtime_invalid_payload"

    def test_unknown_command_is_refused(self) -> None:
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "cmd", "event": "nope", "cid": "c4", "payload": {}})
            ack = ws.receive_json()

        assert ack["error"]["code"] == "realtime_command_unknown"

    def test_unknown_frame_type_and_non_object_frames_error(self) -> None:
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "mystery"})
            assert ws.receive_json()["error"]["code"] == "realtime_invalid_frame"

            ws.send_text("[1, 2, 3]")
            assert ws.receive_json()["error"]["code"] == "realtime_invalid_frame"

    def test_malformed_governance_fields_are_refused_not_weakened(self) -> None:
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            for field, value in (
                ("idempotency_key", {"k": 1}),  # would dedup on a repr string
                ("idempotency_key", 42),
                ("deadline_budget", "5.0"),  # would silently bind no deadline
                ("deadline_budget", True),
                ("deadline_budget", -1),
            ):
                ws.send_json(
                    {
                        "type": "cmd",
                        "event": "note.create",
                        "cid": "g",
                        "payload": {"text": "hi"},
                        field: value,
                    }
                )
                ack = ws.receive_json()
                assert ack["cid"] == "g"
                assert ack["error"]["code"] == "realtime_invalid_frame"

            # valid governance fields still dispatch
            ws.send_json(
                {
                    "type": "cmd",
                    "event": "note.create",
                    "cid": "ok",
                    "payload": {"text": "hi"},
                    "idempotency_key": "k-1",
                    "deadline_budget": 5,
                }
            )
            assert ws.receive_json()["data"] == {"note_id": "note:hi"}

    def test_inflight_limit_error_acks_without_running(self) -> None:
        import asyncio as aio

        async def _slow(args: _CreateNote) -> _NoteAck:
            await aio.sleep(30)
            return _NoteAck(note_id="never")  # pragma: no cover - cancelled at close

        registry = OperationRegistry().set_handler("slow", lambda _ctx: _slow).freeze()
        commands = (
            RealtimeCommandRoute[Any, Any](
                event="slow", operation="slow", payload_type=_CreateNote
            ),
        )
        ctx = context_from_deps(MockDepsModule(state=MockState())())
        router = APIRouter()
        attach_realtime_ws_route(
            router,
            ctx_dep=lambda: ctx,
            resolve=_resolver,
            mailbox_factory=lambda _ctx: InMemoryRealtimeMailbox(),
            cursors_factory=lambda _ctx: InMemoryMailboxCursors(),
            registry=registry,
            commands=commands,
            max_inflight_commands=1,
        )
        app = FastAPI()
        app.include_router(router)
        client = TestClient(app)

        with client.websocket_connect("/realtime/ws") as ws:
            # s1 occupies the single slot (its handler sleeps); s2 must be refused
            # without running, not queued behind it
            ws.send_json({"type": "cmd", "event": "slow", "cid": "s1", "payload": {"text": "x"}})
            ws.send_json({"type": "cmd", "event": "slow", "cid": "s2", "payload": {"text": "x"}})

            ack = ws.receive_json()
            assert ack["cid"] == "s2"
            assert ack["error"]["code"] == "realtime_commands_limit"

    def test_oversized_frame_closes_the_socket(self) -> None:
        client, _ = _build(with_commands=True, max_frame_bytes=64)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_text(json.dumps({"type": "cmd", "payload": "x" * 200}))

            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1009


class TestReauth:
    def test_same_principal_reauth_acks_ok(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "realtime.reauth", "cid": "r1", "auth": {"token": "fresh"}})
            ack = ws.receive_json()

        assert ack == {"type": "ack", "cid": "r1", "data": {"ok": True}}

    def test_reauth_to_a_different_principal_is_refused(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "realtime.reauth", "cid": "r2", "auth": {"token": "other"}})
            ack = ws.receive_json()

        assert ack["cid"] == "r2"
        assert "same principal" in ack["error"]["detail"]
        assert ack["error"]["kind"] == "authentication"

    def test_reauth_to_a_delegated_identity_is_refused(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "realtime.reauth", "cid": "r4", "auth": {"token": "delegated"}})
            ack = ws.receive_json()

        assert ack["cid"] == "r4"
        assert ack["error"]["code"] == "delegate_denied"

    def test_reauth_resolving_anonymous_is_refused(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_json({"type": "realtime.reauth", "cid": "r3", "auth": {"token": "anon"}})
            ack = ws.receive_json()

        assert ack["cid"] == "r3" and ack["error"]["kind"] == "authentication"


class TestWiring:
    def test_commands_without_registry_are_refused(self) -> None:
        with pytest.raises(CoreException):
            attach_realtime_ws_route(
                APIRouter(),
                ctx_dep=lambda: None,  # type: ignore[arg-type, return-value]
                resolve=_resolver,
                mailbox_factory=lambda _ctx: InMemoryRealtimeMailbox(),
                cursors_factory=lambda _ctx: InMemoryMailboxCursors(),
                commands=_COMMANDS,
            )

    def test_duplicate_command_events_are_refused(self) -> None:
        with pytest.raises(CoreException):
            attach_realtime_ws_route(
                APIRouter(),
                ctx_dep=lambda: None,  # type: ignore[arg-type, return-value]
                resolve=_resolver,
                mailbox_factory=lambda _ctx: InMemoryRealtimeMailbox(),
                cursors_factory=lambda _ctx: InMemoryMailboxCursors(),
                registry=_registry(),
                commands=(*_COMMANDS, *_COMMANDS),
            )

    @pytest.mark.parametrize(
        "kwargs",
        [{"max_topics": 0}, {"max_frame_bytes": 0}, {"max_inflight_commands": 0}],
    )
    def test_non_positive_limits_are_refused(self, kwargs: dict[str, int]) -> None:
        with pytest.raises(CoreException):
            attach_realtime_ws_route(
                APIRouter(),
                ctx_dep=lambda: None,  # type: ignore[arg-type, return-value]
                resolve=_resolver,
                mailbox_factory=lambda _ctx: InMemoryRealtimeMailbox(),
                cursors_factory=lambda _ctx: InMemoryMailboxCursors(),
                **kwargs,
            )


class _RecordingPresence:
    def __init__(self) -> None:
        self.joins: list[tuple[str, str]] = []
        self.leaves: list[tuple[str, str]] = []

    async def joined(self, room: str, sid: str) -> None:
        self.joins.append((room, sid))

    async def left(self, room: str, sid: str) -> None:
        self.leaves.append((room, sid))

    async def count(self, room: str) -> int:
        return 0


class TestPresence:
    def test_connection_joins_and_leaves_its_rooms(self) -> None:
        presence = _RecordingPresence()
        client, _ = _build(presence=presence)

        with client.websocket_connect("/realtime/ws?topics=t1") as ws:
            ws.send_json({"type": "realtime.ack", "up_to": "noop"})  # keep the socket busy

        assert [room for room, _ in presence.joins] == [
            f"principal:{_PRINCIPAL}",
            "topic:t1",
        ]
        assert [room for room, _ in presence.leaves] == [room for room, _ in presence.joins]


# ----------------------- #
# perimeter: origin allowlist + credential expiry


class TestOriginAllowlist:
    def test_disallowed_origin_is_refused_with_policy_close(self) -> None:
        client, _ = _build(allowed_origins=["https://app.example.com"])

        with (
            client.websocket_connect(
                "/realtime/ws", headers={"Origin": "https://evil.example"}
            ) as ws,
            pytest.raises(WebSocketDisconnect) as caught,
        ):
            ws.receive_json()

        assert caught.value.code == 1008
        assert "Origin" in str(caught.value.reason)

    def test_allowed_origin_connects(self) -> None:
        client, _ = _build(allowed_origins=["https://app.example.com"])

        with client.websocket_connect(
            "/realtime/ws", headers={"Origin": "https://app.example.com"}
        ) as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()  # a live socket answers with an error frame

        assert frame["type"] == "error"

    def test_an_entry_with_its_default_port_admits_the_browsers_origin(self) -> None:
        client, _ = _build(allowed_origins=["https://app.example.com:443"])

        with client.websocket_connect(
            "/realtime/ws", headers={"Origin": "https://app.example.com"}
        ) as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            assert ws.receive_json()["type"] == "error"

    def test_missing_origin_is_a_non_browser_client_and_passes(self) -> None:
        client, _ = _build(allowed_origins=["https://app.example.com"])

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()

        assert frame["type"] == "error"

    def test_empty_allowlist_is_refused_at_attach(self) -> None:
        with pytest.raises(CoreException, match="allowed_origins"):
            _build(allowed_origins=[])

    def test_a_dev_server_port_range_connects_and_the_range_holds(self) -> None:
        client, _ = _build(allowed_origins=["http://localhost:5173-5199"])

        with client.websocket_connect(
            "/realtime/ws", headers={"Origin": "http://localhost:5181"}
        ) as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            assert ws.receive_json()["type"] == "error"

        with (
            client.websocket_connect(
                "/realtime/ws", headers={"Origin": "http://localhost:5200"}
            ) as ws,
            pytest.raises(WebSocketDisconnect) as caught,
        ):
            # An admitted socket answers with an error frame; a refused one is closed.
            ws.send_text(json.dumps({"type": "nope"}))
            ws.receive_json()

        assert caught.value.code == 1008

    @pytest.mark.parametrize(
        "entry",
        [
            "app.example.com",
            "https://app.example.com:*",
            "http://localhost:9-1",
            "https://*.example.com",
        ],
    )
    def test_a_malformed_entry_is_refused_at_attach(self, entry: str) -> None:
        # It would otherwise never match, refusing the frontend it was meant to admit.
        with pytest.raises(CoreException, match="allowed_origins"):
            _build(allowed_origins=[entry])


class TestOriginFailClosedDefault:
    """No allowlist configured: ambient credentials still get a perimeter.

    A browser cross-site upgrade is the one handshake that launders cookies, so a
    ``Cookie`` + cross-host ``Origin`` combination is refused even when the route
    was attached without ``allowed_origins`` — same-host upgrades (the ordinary
    same-origin app) and cookie-less or non-browser clients are untouched.
    """

    def test_cookie_with_cross_origin_is_refused_without_an_allowlist(self) -> None:
        client, _ = _build()  # allowed_origins=None — the default

        with (
            client.websocket_connect(
                "/realtime/ws",
                headers={"Origin": "https://evil.example", "Cookie": "sid=x"},
            ) as ws,
            pytest.raises(WebSocketDisconnect) as caught,
        ):
            # The probe makes a regression fail fast: a wrongly-live socket answers
            # it with an error *frame* (receive returns, the raises-block fails)
            # instead of this receive blocking forever on a silent connection.
            ws.send_text(json.dumps({"type": "nope"}))
            ws.receive_json()

        assert caught.value.code == 1008
        assert "allowed_origins" in str(caught.value.reason)

    def test_cookie_with_unparseable_origin_is_refused_as_policy_not_server_error(self) -> None:
        # An unmatched bracket fails ``urlsplit`` itself (not just ``.port``) — the
        # forged header must land as the same deliberate origin refusal, not be
        # laundered through the generic internal-error close by ``guard_frame``.
        client, _ = _build()

        with (
            client.websocket_connect(
                "/realtime/ws",
                headers={"Origin": "https://[::1", "Cookie": "sid=x"},
            ) as ws,
            pytest.raises(WebSocketDisconnect) as caught,
        ):
            ws.send_text(json.dumps({"type": "nope"}))
            ws.receive_json()

        assert caught.value.code == 1008
        assert "allowed_origins" in str(caught.value.reason)

    def test_cookie_with_same_host_origin_connects_without_an_allowlist(self) -> None:
        client, _ = _build()

        # The TestClient's Host is ``testserver``; a same-host Origin passes.
        with client.websocket_connect(
            "/realtime/ws",
            headers={"Origin": "http://testserver", "Cookie": "sid=x"},
        ) as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()

        assert frame["type"] == "error"  # a live socket answered

    @pytest.mark.parametrize(
        ("url", "headers"),
        [
            ("wss://testserver/realtime/ws", {"Origin": "http://testserver"}),
            (
                "/realtime/ws",
                {"Origin": "http://testserver", "Sec-Fetch-Site": "cross-site"},
            ),
        ],
        ids=["plain-origin-on-wss", "cross-site-fetch"],
    )
    def test_cookie_with_same_host_origin_of_another_scheme_is_refused(
        self, url: str, headers: dict[str, str]
    ) -> None:
        client, _ = _build()

        with (
            client.websocket_connect(url, headers={**headers, "Cookie": "sid=x"}) as ws,
            pytest.raises(WebSocketDisconnect) as caught,
        ):
            ws.send_text(json.dumps({"type": "nope"}))
            ws.receive_json()

        assert caught.value.code == 1008

    def test_cookieless_cross_origin_still_passes_without_an_allowlist(self) -> None:
        # No ambient credential on the handshake — nothing to launder; the
        # resolver's own authentication is the gate, as before.
        client, _ = _build()

        with client.websocket_connect(
            "/realtime/ws", headers={"Origin": "https://elsewhere.example"}
        ) as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()

        assert frame["type"] == "error"

    def test_cookie_with_cross_origin_passes_when_allowlisted(self) -> None:
        client, _ = _build(allowed_origins=["https://spa.example.com"])

        with client.websocket_connect(
            "/realtime/ws",
            headers={"Origin": "https://spa.example.com", "Cookie": "sid=x"},
        ) as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()

        assert frame["type"] == "error"


class TestCredentialExpiry:
    def test_expired_credential_closes_the_socket(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws?token=expired") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1008
        assert "credential expired" in str(caught.value.reason)

    def test_expiry_close_is_not_defeated_by_a_non_reading_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A client that stops reading parks the sender inside ``send_text`` on TCP
        backpressure — holding the send lock. The expiry close waits for the lock
        only a bounded time and then closes anyway; unbounded, the stalled sender
        would defeat every fail-loud close aimed at exactly that client."""

        import asyncio

        from starlette.websockets import WebSocket as _StarletteWebSocket

        from forze_fastapi.realtime import ws as ws_module

        # Shrink the bound so the test discriminates in ~a second.
        monkeypatch.setattr(ws_module, "_CLOSE_LOCK_TIMEOUT_SECONDS", 0.3)

        async def stuck_send_text(self: Any, data: str) -> None:
            # Simulated TCP backpressure: the send never completes, so the send
            # lock is held for the socket's whole remaining lifetime.
            del data
            await asyncio.Event().wait()

        monkeypatch.setattr(_StarletteWebSocket, "send_text", stuck_send_text)

        mailbox = InMemoryRealtimeMailbox()
        client, _ = _build(mailbox=mailbox)
        asyncio.run(_seed(mailbox, count=1))  # one frame parks the sender mid-send

        with client.websocket_connect("/realtime/ws?token=expiring-soon") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1008
        assert "credential expired" in str(caught.value.reason)

    def test_expiry_close_survives_even_a_stuck_close(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The close frame goes into the same stuffed buffer as ordinary sends, so the
        close itself is bounded too: when both the sender and the close hang, the
        guard still finishes its raise and tears the connection down via the
        task-group unwind instead of wedging inside ``websocket.close``."""

        import asyncio
        import threading

        from starlette.websockets import WebSocket as _StarletteWebSocket

        from forze_fastapi.realtime import ws as ws_module

        monkeypatch.setattr(ws_module, "_CLOSE_LOCK_TIMEOUT_SECONDS", 0.3)

        async def stuck_send(self: Any, *args: Any, **kwargs: Any) -> None:
            await asyncio.Event().wait()

        close_calls = {"n": 0}

        async def stuck_close(self: Any, *args: Any, **kwargs: Any) -> None:
            close_calls["n"] += 1
            await asyncio.Event().wait()

        monkeypatch.setattr(_StarletteWebSocket, "send_text", stuck_send)
        monkeypatch.setattr(_StarletteWebSocket, "close", stuck_close)

        # No close frame can ever reach the wire here, so the client never sees a
        # disconnect — the observable is the guard COMPLETING its raise (the line
        # right after the bounded close timed out). Record it by subclassing the
        # exception the guard instantiates from the module namespace.
        guard_raised = threading.Event()
        real_disconnect = ws_module.WebSocketDisconnect

        class _RecordingDisconnect(real_disconnect):  # type: ignore[misc, valid-type]
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                guard_raised.set()
                super().__init__(*args, **kwargs)

        monkeypatch.setattr(ws_module, "WebSocketDisconnect", _RecordingDisconnect)

        mailbox = InMemoryRealtimeMailbox()
        client, _ = _build(mailbox=mailbox)
        asyncio.run(_seed(mailbox, count=1))  # one frame parks the sender mid-send

        with client.websocket_connect("/realtime/ws?token=expiring-soon"):
            # ~300ms deadline + 0.3s lock timeout + 0.3s close timeout, then the raise.
            assert guard_raised.wait(timeout=10.0), "guard wedged behind the stuck close"

        assert close_calls["n"] == 1  # the close WAS attempted — and abandoned, bounded

    def test_expiry_recheck_lets_a_fresh_credential_win(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The re-read right before closing exists so a reauth landing between the
        deadline check and the close wins. Deterministically exercised with a
        scripted clock: the first wake reads a 'now' past the deadline, the recheck
        reads one before it — the guard must continue, not close."""

        from datetime import timedelta as _td

        from forze_fastapi.realtime import ws as ws_module

        real_utcnow = ws_module.utcnow
        calls = {"n": 0}

        def scripted_utcnow() -> Any:
            calls["n"] += 1
            # First guard iteration: the outer read believes the credential expired…
            if calls["n"] == 1:
                return real_utcnow() + _td(seconds=10)
            # …and the recheck sees the (unchanged) deadline still in the future.
            return real_utcnow()

        monkeypatch.setattr(ws_module, "utcnow", scripted_utcnow)

        client, _ = _build()

        with client.websocket_connect("/realtime/ws?token=expiring-soon") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()  # the REAL deadline (~300ms) still closes it

        assert caught.value.code == 1008
        assert calls["n"] >= 3  # the second-chance recheck actually ran

    def test_reauth_acknowledged_during_an_in_flight_expiry_close_keeps_the_socket_open(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A reauth that lands and is acknowledged while the expiry close waits for the
        send path swaps in a fresh credential; the close must re-check the identity once
        it has the send path and leave the connection open."""

        from forze_fastapi.realtime import ws as ws_module

        gate = _CloseLockGate()
        monkeypatch.setattr(ws_module, "asyncio", _AsyncioProxy(gate))
        monkeypatch.setattr(ws_module, "_EXPIRY_CHECK_CEILING_SECONDS", 0.05)

        client, _ = _build()

        with client.websocket_connect("/realtime/ws?token=expiring-later") as ws:
            gate.arm()
            assert gate.entered.wait(timeout=5.0), "the expiry close never reached the send path"

            ws.send_json({"type": "realtime.reauth", "cid": "r", "auth": {"token": "fresh"}})
            ack = ws.receive_json()
            assert ack == {"type": "ack", "cid": "r", "data": {"ok": True}}

            gate.release_guard()
            assert gate.guard_released.wait(timeout=5.0), "the close never released the send path"

            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()

        assert frame["type"] == "error"

    def test_unexpiring_credential_stays_connected(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()

        assert frame["type"] == "error"

    def test_naive_expires_at_is_refused_at_construction(self) -> None:
        # a naive datetime cannot be compared against the aware enforcement clock —
        # unrefused it would surface as a TypeError killing the connection at
        # expiry-check time instead of an actionable error where it was resolved
        from datetime import datetime

        with pytest.raises(CoreException) as caught:
            WsConnection(
                authn=AuthnIdentity(principal_id=_PRINCIPAL),
                expires_at=datetime(2026, 1, 1),
            )

        assert caught.value.code == "realtime_expiry_naive"


# ----------------------- #
# hostile frames must cost the frame (or a deliberate close), never a teardown


class TestHostileFrames:
    def test_binary_frame_closes_deliberately_with_1003(self) -> None:
        # receive_text would surface a binary frame as a KeyError escaping every
        # except* clause — the route must instead refuse it with a clean 1003 close
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_bytes(b"\x00\x01\x02")

            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1003

    def test_unserializable_ack_costs_an_error_ack_not_the_connection(self) -> None:
        # note.when returns a datetime through an untyped ack: json.dumps raises AFTER
        # guard_frame — unguarded, that TypeError would cancel every in-flight command
        client, _ = _build(with_commands=True)

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_text(
                json.dumps(
                    {"type": "cmd", "event": "note.when", "cid": 1, "payload": {"text": "x"}}
                )
            )
            frame = ws.receive_json()

            # the internal-kind detail is scrubbed on the wire (no server internals
            # leak); the code still names the failure for the client
            assert frame == {
                "type": "ack",
                "cid": 1,
                "error": {
                    "detail": "Internal server error",
                    "code": "realtime_ack_unserializable",
                    "kind": "internal",
                },
            }

            # the socket survives: the next command still dispatches normally
            ws.send_text(
                json.dumps(
                    {"type": "cmd", "event": "note.create", "cid": 2, "payload": {"text": "ok"}}
                )
            )
            after = ws.receive_json()

        assert after == {"type": "ack", "cid": 2, "data": {"note_id": "note:ok"}}


class TestExpiryRecheck:
    def test_credential_expiring_after_connect_is_enforced_when_the_deadline_passes(self) -> None:
        # not expired at connect: the guard's interruptible wait times out at the
        # deadline, re-checks the live session, and only then closes — this drives
        # the timeout-recheck cycle (a past-expiry connect closes on the first check)
        client, _ = _build()

        with client.websocket_connect("/realtime/ws?token=expiring-soon") as ws:
            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()  # blocks until the deadline passes server-side

        assert caught.value.code == 1008
        assert "credential expired" in str(caught.value.reason)


class TestMalformedText:
    def test_non_json_text_frame_costs_an_error_frame_not_the_connection(self) -> None:
        client, _ = _build()

        with client.websocket_connect("/realtime/ws") as ws:
            ws.send_text("definitely{not json")
            frame = ws.receive_json()

            assert frame["type"] == "error"
            assert frame["error"]["code"] == "realtime_invalid_frame"

            # the socket survived — the next frame is still served
            ws.send_text(json.dumps({"type": "mystery"}))
            assert ws.receive_json()["error"]["code"] == "realtime_invalid_frame"


class TestControlFrameBackstop:
    def test_an_unserializable_control_frame_costs_one_frame_not_the_socket(self) -> None:
        # The envelope coerces its context, so through the public API every control
        # frame serializes — this backstop is for whatever regresses that next. A
        # poisoned renderer stands in for the regression: the first error frame's
        # payload cannot serialize, and the guard must swap in the masked fallback
        # (which never carries context) instead of letting the TypeError unwind the
        # task group and cancel the socket.
        from unittest.mock import patch

        from forze_fastapi.realtime import ws as ws_module

        real = ws_module._render_error
        calls = {"n": 0}

        def _poisoned(envelope: Any) -> dict[str, Any]:
            calls["n"] += 1

            if calls["n"] == 1:
                return {"bad": object()}  # json.dumps chokes: the backstop must eat it

            return real(envelope)

        client, _ = _build()

        with patch.object(ws_module, "_render_error", _poisoned):
            with client.websocket_connect("/realtime/ws") as ws:
                ws.send_json({"type": "mystery"})  # → error frame → poisoned render
                frame = ws.receive_json()

                assert frame["type"] == "error"
                assert frame["error"]["code"] == "realtime_frame_unserializable"

                # the connection survived — the next frame is still served, and the
                # renderer is healthy again
                ws.send_json({"type": "mystery"})
                assert ws.receive_json()["error"]["code"] == "realtime_invalid_frame"


class _GatedWsMailbox:
    """Parks the replay stream before yielding entry ``hold_after + 1``, releasing it
    once an ack's trim lands — so a test can ack mid-drain deterministically."""

    def __init__(self, inner: InMemoryRealtimeMailbox, *, hold_after: int) -> None:
        self.inner = inner
        self.hold_after = hold_after
        self.gate = asyncio.Event()
        self.trimmed: list[list[str]] = []  # retained snapshot after each trim

    async def replay_since(self, *, principal: str, since: Any) -> Any:
        delivered = 0

        async for entry in self.inner.replay_since(principal=principal, since=since):
            if delivered >= self.hold_after:
                await self.gate.wait()

            yield entry
            delivered += 1

    async def trim(self, *, principal: str, before: Any) -> None:
        await self.inner.trim(principal=principal, before=before)
        rows = await self.inner.read_since(principal=principal, since=None)
        self.trimmed.append([e.event_id for e in rows])
        self.gate.set()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)


class TestMidReplayAckClamp:
    def test_mid_replay_ack_is_clamped_to_the_run_proven_floor(self) -> None:
        # The socket acks e2 while e3 is still draining: the cumulative claim must
        # stop at the run-proven floor (e1 — proven when e2 drained past it), so the
        # trim removes only e1. Unclamped, the cursor would land on e2 and the trim
        # would delete deeper into the undrained backlog.
        inner = InMemoryRealtimeMailbox()
        ids = asyncio.run(_seed(inner))
        mailbox = _GatedWsMailbox(inner, hold_after=2)  # parks before e3
        client, _ = _build(mailbox=mailbox)  # type: ignore[arg-type]

        with client.websocket_connect("/realtime/ws?device_id=d1") as ws:
            assert [ws.receive_json()["id"] for _ in range(2)] == ids[:2]

            ws.send_json({"type": "realtime.ack", "up_to": ids[1]})  # e2, mid-drain

            # the trim releases the gate, so receiving e3 proves the ack landed
            assert ws.receive_json()["id"] == ids[2]

        assert mailbox.trimmed[0] == [ids[1], ids[2]]  # only e1 claimed — clamped

    def test_ack_before_anything_is_proven_claims_nothing(self) -> None:
        # Parked before the first entry: nothing is run-proven delivered, so an ack
        # has no floor to stand on — it must not move the cursor or trim at all
        # (moving it would freeze a bogus floor AND let the trim eat the backlog).
        import time

        inner = InMemoryRealtimeMailbox()
        ids = asyncio.run(_seed(inner))
        mailbox = _GatedWsMailbox(inner, hold_after=0)  # parks before e1
        client, _ = _build(mailbox=mailbox)  # type: ignore[arg-type]

        with client.websocket_connect("/realtime/ws?device_id=d1") as ws:
            ws.send_json({"type": "realtime.ack", "up_to": ids[0]})
            time.sleep(0.15)  # let the ack frame be processed while the drain is parked

        assert mailbox.trimmed == []  # the refused ack never reached the trim
        retained = asyncio.run(inner.read_since(principal=str(_PRINCIPAL), since=None))
        assert [e.event_id for e in retained] == ids  # backlog intact


# ....................... #

_ROUTE_TENANT = uuid4()

# A tenant resolver of the deployment's own, beside the mock's fallback one on "main": the
# real-on-one-route, fallback-on-another hybrid is tenanted on every route.
_TENANCY = (
    pytest.param(Deps.routed({TenantResolverDepKey: {"api": lambda _ctx: object()}}), id="routed"),
    pytest.param(Deps.plain({TenantResolverDepKey: lambda _ctx: object()}), id="plain"),
)


async def _hand_written(connect: WsConnect) -> WsConnection:
    """An app's own resolver: no tenancy check of its own."""

    auth = connect.auth or {}
    token = auth.get("token") or connect.websocket.query_params.get("token")

    return WsConnection(
        authn=AuthnIdentity(principal_id=_PRINCIPAL),
        tenant=None if token == "untenanted" else _ROUTE_TENANT,
    )


class TestTheRouteRequiresATenant:
    """The route refuses an untenanted connection itself, whoever wrote the resolver."""

    @pytest.mark.parametrize("tenancy", _TENANCY)
    def test_an_untenanted_connection_is_refused(self, tenancy: Deps) -> None:
        client, _ = _build(resolve=_hand_written, extra=(tenancy,))

        with (
            client.websocket_connect("/realtime/ws?token=untenanted") as ws,
            pytest.raises(WebSocketDisconnect) as caught,
        ):
            ws.send_text(json.dumps({"type": "nope"}))
            ws.receive_json()

        assert caught.value.code == 1008
        assert "Tenant identity is required" in str(caught.value.reason)

    @pytest.mark.parametrize("tenancy", _TENANCY)
    def test_a_reauth_resolving_no_tenant_is_refused_and_keeps_the_tenant(
        self, tenancy: Deps
    ) -> None:
        client, _ = _build(resolve=_hand_written, extra=(tenancy,))

        with client.websocket_connect("/realtime/ws?token=t") as ws:
            ws.send_json({"type": "realtime.reauth", "cid": "r1", "auth": {"token": "untenanted"}})
            refused = ws.receive_json()
            # Still bound to its tenant: a reauth resolving that same tenant is accepted.
            ws.send_json({"type": "realtime.reauth", "cid": "r2", "auth": {"token": "t"}})
            kept = ws.receive_json()

        assert refused["cid"] == "r1"
        assert refused["error"]["code"] == "tenant_required"
        assert kept == {"type": "ack", "cid": "r2", "data": {"ok": True}}

    def test_without_tenancy_wired_an_untenanted_connection_is_served(self) -> None:
        client, _ = _build(resolve=_hand_written)

        with client.websocket_connect("/realtime/ws?token=untenanted") as ws:
            ws.send_text(json.dumps({"type": "nope"}))

            assert ws.receive_json()["type"] == "error"


# ....................... #


class TestSecurityFloorChange:
    """A connection verified under an earlier floor reconnects, and is verified again."""

    def _build(
        self,
        monkeypatch: pytest.MonkeyPatch,
        record: SecurityFloorRecord | None = None,
        *,
        policy_epoch: int = 5,
    ) -> tuple[TestClient, SecurityFloorState]:
        from forze_fastapi.realtime import ws as ws_module

        monkeypatch.setattr(ws_module, "_EXPIRY_CHECK_CEILING_SECONDS", 0.05)
        floor = SecurityFloorState(policy_epoch=policy_epoch)
        floor.apply(record or floor_record(3), now=utcnow())
        client, _ = _build(extra=(Deps.plain({SecurityFloorDepKey: floor}),))

        return client, floor

    @pytest.mark.parametrize(
        "record",
        [floor_record(4), floor_record(3, withdrawn={"read": ["fzev1/chacha20-poly1305"]})],
        ids=["raise", "withdrawal-at-the-same-epoch"],
    )
    def test_a_connection_admitted_before_it_gets_1012(
        self, monkeypatch: pytest.MonkeyPatch, record: SecurityFloorRecord
    ) -> None:
        client, floor = self._build(monkeypatch)

        # A credential lasting 300 ms: without the floor check the close is 1008, not a hang.
        with client.websocket_connect("/realtime/ws?token=expiring-soon") as ws:
            assert floor.observe(record, now=utcnow())

            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1012
        assert caught.value.reason == "security floor changed - reauthenticate"

    def test_a_grant_that_ends_unobserved_gets_1012(self, monkeypatch: pytest.MonkeyPatch) -> None:
        client, _ = self._build(
            monkeypatch, floor_record(3, grants=(epoch_grant(2),)), policy_epoch=2
        )

        with client.websocket_connect("/realtime/ws?token=expiring-soon") as ws:
            advance_floor_clock(monkeypatch, timedelta(hours=2))  # no operation, no refresh

            with pytest.raises(WebSocketDisconnect) as caught:
                ws.receive_json()

        assert caught.value.code == 1012

    def test_a_connection_admitted_after_it_stays(self, monkeypatch: pytest.MonkeyPatch) -> None:
        client, floor = self._build(monkeypatch)
        floor.observe(floor_record(4), now=utcnow())

        with client.websocket_connect("/realtime/ws") as ws:
            time.sleep(0.2)  # several checks
            ws.send_json({"type": "realtime.reauth", "cid": "r", "auth": {"token": "fresh"}})

            assert ws.receive_json()["data"] == {"ok": True}

    def test_reauth_acknowledged_during_an_in_flight_floor_close_keeps_the_socket_open(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The floor-change close shares the credential-expiry close's post-send-path
        re-check: a reauth that re-verifies under the new floor while the 1012 close waits
        keeps the connection open."""

        from forze_fastapi.realtime import ws as ws_module

        gate = _CloseLockGate()
        monkeypatch.setattr(ws_module, "asyncio", _AsyncioProxy(gate))
        client, floor = self._build(monkeypatch)

        with client.websocket_connect("/realtime/ws") as ws:
            gate.arm()
            assert floor.observe(floor_record(4), now=utcnow())
            assert gate.entered.wait(timeout=5.0), "the floor close never reached the send path"

            ws.send_json({"type": "realtime.reauth", "cid": "r", "auth": {"token": "fresh"}})
            ack = ws.receive_json()
            assert ack == {"type": "ack", "cid": "r", "data": {"ok": True}}

            gate.release_guard()
            assert gate.guard_released.wait(timeout=5.0), "the close never released the send path"

            ws.send_text(json.dumps({"type": "nope"}))
            frame = ws.receive_json()

        assert frame["type"] == "error"
