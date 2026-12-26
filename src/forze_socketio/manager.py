"""Client managers whose room fan-out schedules nothing for a send that does not wait.

python-socketio's :class:`~socketio.async_manager.AsyncManager` encodes a room's frame
once, then starts one ``asyncio`` task per receiving socket and waits on them all.
Queuing a frame on a socket is a ``put`` on its Engine.IO queue, which does not wait, so
at a few thousand sockets in a room, scheduling those tasks is most of what the event loop
does. The managers here start each socket's send as an *eager* task instead: it runs at
once, and one that completes without waiting is never scheduled on the loop at all.

A send that does wait, such as one closing a socket whose ping timed out (which runs that
socket's disconnect handler), carries on beside the others exactly as the library's task
would, and a caller that stops waiting on the emit, as the gateway's ``emit_timeout``
does, leaves every send already started to finish. The same packets reach the same
sockets; the one difference is that a send which fails is logged and skipped, where the
library's task fails unobserved.

A task factory the application installed on the loop is honoured: each send then goes
through it, as the library's would, and the saving is the factory's to give.

An emit with a callback needs a distinct packet per socket and keeps the library's path.
This relies on python-socketio internals (``get_participants``, ``_send_eio_packet``, the
Engine.IO packet class), which is why forze owns it and pins the versions it supports.
"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from functools import partial
from types import ModuleType
from typing import Any
from urllib.parse import urlsplit

import attrs
from socketio import async_manager, packet
from socketio.async_manager import AsyncManager
from socketio.async_redis_manager import AsyncRedisManager

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
    channel_of,
)
from forze.base.logging import Logger

# ----------------------- #

_logger = Logger("socketio.fanout")

_eio_packet: Any = async_manager.eio_packet  # type: ignore[attr-defined]  # pyright: ignore[reportAttributeAccessIssue]
"""The Engine.IO packet module python-socketio frames with, taken from it rather than imported
from a package forze does not depend on directly."""


class FanoutManager(AsyncManager):
    """An in-process client manager that fans a room out without a task per socket."""

    async def emit(  # type: ignore[override]
        self,
        event: str,
        data: Any,
        namespace: str,
        room: Any = None,
        skip_sid: Any = None,
        callback: Any = None,
        to: Any = None,
        **kwargs: Any,
    ) -> None:
        if callback is not None:
            await super().emit(
                event,
                data,
                namespace,
                room=room,
                skip_sid=skip_sid,
                callback=callback,
                to=to,
                **kwargs,
            )
            return

        room = to or room

        if namespace not in self.rooms:
            return

        # The library's argument shape: a tuple spreads into several arguments, anything
        # else but None is one.
        args: list[Any] = (
            list(data)  # pyright: ignore[reportUnknownArgumentType]
            if isinstance(data, tuple)
            else ([] if data is None else [data])
        )

        skipped = skip_sid if isinstance(skip_sid, list) else [skip_sid]
        encoded = self.server.packet_class(
            packet.EVENT, namespace=namespace, data=[event, *args]
        ).encode()
        frames = [
            _eio_packet.Packet(_eio_packet.MESSAGE, part)
            for part in (encoded if isinstance(encoded, list) else [encoded])
        ]

        send: Callable[[str, Any], Awaitable[None]] = self.server._send_eio_packet  # type: ignore[attr-defined]  # pyright: ignore[reportAttributeAccessIssue]
        loop = asyncio.get_running_loop()
        # An application's own task factory (instrumentation, a Task subclass) sees every send,
        # as it would the library's; the eager start is only the default's replacement.
        factory = loop.get_task_factory()
        waiting: list[asyncio.Task[None]] = []

        # A copy of the room: a send that closes a socket changes the room under us.
        for sid, eio_sid in self.get_participants(namespace, room):
            if sid in skipped:
                continue

            sending = _send_frames(send, eio_sid, frames)
            task = (
                asyncio.eager_task_factory(loop, sending)
                if factory is None
                else loop.create_task(sending)
            )

            if task.done():
                _report(task, sid)

            else:
                task.add_done_callback(partial(_report, sid=sid))
                waiting.append(task)

        if waiting:
            # Not cancelled if the caller stops waiting: each send started is left to finish,
            # as the library's tasks are.
            await asyncio.wait(waiting)


# ....................... #


async def _send_frames(
    send: Callable[[str, Any], Awaitable[None]], eio_sid: str, frames: Sequence[Any]
) -> None:
    """One socket's frames, in order."""

    for frame in frames:
        await send(eio_sid, frame)


def _report(task: "asyncio.Task[None]", sid: str) -> None:
    """Log a send that failed, so its exception is retrieved rather than left unobserved."""

    if task.cancelled():
        return

    if (error := task.exception()) is not None:
        _logger.debug("Skipped a socket that went away mid fan-out", sid=sid, error=repr(error))


# ....................... #


class FanoutRedisManager(AsyncRedisManager, FanoutManager):
    """The Redis backplane, delivering each host's share of a room through :class:`FanoutManager`.

    The backplane hands a message to its local delivery with ``super().emit``, which this
    class's method order resolves to :class:`FanoutManager` before the library's manager.

    Its leg to Redis is admitted each time it connects, under ``forze_socketio:FanoutRedisManager``,
    with the guard :meth:`adopt_transport_guard` bound, else one that reports and never
    refuses. Where the policy asks for a CA file or a TLS 1.3 floor, a ``rediss`` URL that sets
    neither gets them as Redis options.
    """

    transport_target = "forze_socketio:FanoutRedisManager"
    """The target the backplane's leg is judged and exempted under."""

    def __init__(
        self,
        *args: Any,
        transport_guard: TransportGuard | None = None,
        **kwargs: Any,
    ) -> None:
        """Take python-socketio's arguments as its manager does.

        :param transport_guard: The guard the leg is admitted with until
            :meth:`adopt_transport_guard` binds another, judging it here first; ``None`` reports
            and never refuses.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when
            *transport_guard* refuses the leg.
        """

        super().__init__(*args, **kwargs)
        self.__guard = transport_guard
        self.__owner = object()
        self.__options: dict[str, Any] = dict(self.redis_options)

        # python-socketio retries a failed connect and logs, so a refusal is raised here once.
        if transport_guard is not None:
            self.__admit()

    # ....................... #

    def adopt_transport_guard(self, guard: TransportGuard) -> None:
        """Bind *guard* and judge the leg with it now, before the backplane connects.

        The previous guard's evidence for this manager's leg goes inside the change, so a
        refusal leaves it as it was.

        :raises CoreException: ``configuration``, code ``core.transport.refused``, when *guard*
            refuses the leg.
        """

        previous = self.__guard

        if previous is None:
            options, leg = _backplane_leg(self.redis_url, self.__options, guard.policy)

            with guard.changing(guard):
                guard.check(leg)
                guard.admit(leg, owner=self.__owner)

            self.redis_options = options
            self.__guard = guard
            return

        options, leg = _backplane_leg(self.redis_url, self.__options, guard.policy)

        with previous.changing(guard):
            guard.check(leg)

            if guard is not previous:
                previous.forget(self.__owner)

            guard.admit(leg, owner=self.__owner)

        self.redis_options = options
        self.__guard = guard

    # ....................... #

    def forget_transport_evidence(self) -> None:
        """Forget the evidence this manager's leg holds, keeping the guard it is bound to.

        Beyond the evidence TTL the manager no longer refreshes stale probes; it may still
        reconnect and admit its leg again. Idempotent.
        """

        guard = self.__guard

        if guard is not None:
            guard.forget(self.__owner)

    # ....................... #

    def _redis_connect(self) -> None:
        self.__admit()
        super()._redis_connect()  # type: ignore[misc]  # untyped in the stubs

    # ....................... #

    def __admit(self) -> None:
        guard = self.__guard or DEFAULT_TRANSPORT_GUARD
        options, leg = _backplane_leg(self.redis_url, self.__options, guard.policy)

        with guard.changing(guard):
            guard.admit(leg, owner=self.__owner)

        self.redis_options = options


# ....................... #


def _backplane_leg(
    url: str, options: dict[str, Any], policy: TransportPolicy
) -> tuple[dict[str, Any], TransportLeg]:
    """The Redis options the backplane connects with, *options* filled where *policy* asks, and
    the leg they open. redis-py does not take forze's context, so the leg is never probed.

    A ``redis``, ``rediss`` or ``unix`` URL is read as the Redis client reads it. Any other
    scheme python-socketio takes (Valkey, Sentinel) is undetermined, as is every URL where
    redis-py is not installed.
    """

    target = FanoutRedisManager.transport_target
    scheme = url.partition("://")[0].lower()
    reader = _redis_reader() if scheme in ("redis", "rediss", "unix") else None

    if reader is None:
        try:
            parts = urlsplit(url)
            host, port = parts.hostname, parts.port

        except ValueError:
            host, port = None, None

        # A Sentinel's master is wherever the Sentinel names it, so the Sentinel's host is not
        # the data connection's channel.
        discovered = scheme.endswith("+sentinel")

        return dict(options), TransportLeg(
            target=target,
            kind="realtime",
            host=host,
            channel=channel_of(host) if host and not discovered else "tcp",
            encrypted=None,
            verifies_chain=None,
            verifies_hostname=None,
            min_tls=None,
            stack="python-ssl",
            policy_context=False,
            port=port,
        )

    fills = reader.client_options(url, policy)
    ca_options = ("ssl_ca_certs", "ssl_ca_path", "ssl_ca_data")
    # redis-py loads no CA option it reads as unset (None, empty): it keeps no fill out.
    own = {name: value for name, value in options.items() if value or name not in ca_options}

    # redis-py loads every CA option it is given: the policy's stays out beside any of the caller's.
    if any(name in own for name in ca_options):
        fills.pop("ssl_ca_certs", None)

    filled = {**fills, **own}
    leg = reader.leg(url, target=target, options=filled)
    # The reader has parsed the URL, so its port reads.
    port = None if scheme == "unix" else urlsplit(url).port or 6379

    return filled, attrs.evolve(leg, kind="realtime", port=port)


def _redis_reader() -> ModuleType | None:
    """The Redis URL reader, ``None`` without redis-py, which python-socketio loads only to
    connect."""

    try:
        from . import _redis_transport

    except ImportError:
        return None

    return _redis_transport
