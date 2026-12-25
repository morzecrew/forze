from pydantic import SecretStr

from forze_rabbitmq._compat import require_rabbitmq

require_rabbitmq()

# ....................... #

import asyncio
import ssl
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import Any, final

import attrs
from aio_pika import DeliveryMode, ExchangeType, Message, connect_robust
from aio_pika.abc import (
    AbstractChannel,
    AbstractIncomingMessage,
    AbstractQueue,
    AbstractRobustConnection,
)
from yarl import URL

from forze.application.contracts.queue import resolve_delivery_delay
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.base.exceptions import exc
from forze.base.primitives import (
    ContextScopedResource,
    GuardedLifecycle,
    RetainedHandle,
    RetainedHandleLedger,
    uuid4,
)

from .. import transport
from .._logger import logger
from .errors import exc_interceptor
from .port import RabbitMQClientPort
from .types import RabbitMQQueueMessage
from .value_objects import RabbitMQConfig

# ----------------------- #


def _with_heartbeat(dsn: str, heartbeat: timedelta) -> URL:
    """Return *dsn* carrying the configured AMQP heartbeat as a query parameter.

    Not a ``heartbeat=`` keyword to ``connect_robust``: aio-pika's ``make_url`` returns a
    supplied URL untouched and drops every other keyword with it, so the value never reached
    the broker and the connection silently used the driver default. The keyword also stopped
    type-checking in aio-pika 10, which is what surfaced it — the call had been a no-op for
    as long as a DSN was passed, which is always.

    The configured value wins over one already in the DSN: it is the explicit setting, and
    ``RabbitMQConfig`` validates it.

    The ``int`` conversion is lossless because ``RabbitMQConfig`` refuses anything that is
    not a whole number of seconds ≥ 1 — AMQP carries the heartbeat as whole seconds and
    reads 0 as *disabled*, so truncating here would silently turn off the very thing being
    configured.
    """

    return URL(dsn).update_query(heartbeat=str(int(heartbeat.total_seconds())))


# ----------------------- #

_KEY_HEADER = "forze_key"
"""Reserved AMQP header carrying the partitioning key; wins over caller headers."""

_RESERVED_HEADERS = frozenset({_KEY_HEADER})
"""Header names owned by the transport: caller values are overwritten and
the keys are excluded from the caller-visible ``headers`` mapping on read."""

_INTERNAL_HEADER_PREFIX = "x-"
"""Broker-internal AMQP headers (``x-death`` and friends) excluded from the
caller-visible ``headers`` mapping on read."""

_DELAY_QUEUE_SUFFIX = ".__forze_delay"
"""Suffix for the per-delay-value DLX queues paired with a work queue."""

_DLQ_SUFFIX = ".dlq"
"""Suffix for the dead-letter queue bound to a configured ``dead_letter_exchange``."""

_DELIVERY_HEADER = "x-forze-delivery"
"""Client-maintained redelivery counter (survives ``nack(requeue=True)`` republish)."""

_RABBITMQ_MAX_EXPIRATION_MS = 2**32 - 1
"""Upper bound for TTL/expiry values (milliseconds) on the wire."""

_DELAY_QUEUE_EXPIRES_FACTOR = 10
"""Idle ``x-expires`` for a delay queue, as a multiple of its TTL."""

_DELAY_QUEUE_MIN_EXPIRES_MS = 60_000
"""Floor for delay-queue ``x-expires`` so very short delays do not race
queue deletion against in-flight publishes."""

_DELAY_QUEUE_MAX_EXPIRES_GRACE_MS = 24 * 60 * 60 * 1000
"""Cap on how long past its TTL an idle delay queue may linger (24h), so
very long one-off delays do not pin broker resources for ~10x their TTL."""

_DEFAULT_RECEIVE_WINDOW = timedelta(seconds=2)
"""Bounded wait window for :meth:`RabbitMQClient.receive` when *timeout* is unset.

Keeps ``receive(timeout=None)`` a bounded call: it returns whatever messages
arrived within the window instead of blocking until a full batch shows up.
"""

# ....................... #

_STARTING = "starting"
_READY = "ready"
_CLOSING = "closing"
_FAILED = "failed"
_CLOSED = "closed"


@attrs.define(slots=True, eq=False)
class _RMQGeneration:
    """One connection generation and the evidence token that owns it."""

    guard: TransportGuard
    state: str = _STARTING
    bindings: list[TransportGuard] = attrs.field(factory=list)
    connection: AbstractRobustConnection | None = None
    pending_channel: AbstractChannel | None = None
    pending_generation: int = 0
    leases: int = 0
    leases_idle: asyncio.Event = attrs.field(factory=asyncio.Event)
    seeded: bool = False
    purge_key: object = attrs.field(factory=object, init=False)
    ledger: RetainedHandleLedger = attrs.field(
        default=attrs.Factory(
            lambda self: RetainedHandleLedger(owner=self),
            takes_self=True,
        ),
        init=False,
    )

    def __attrs_post_init__(self) -> None:
        self.leases_idle.set()

    def bind(self, guard: TransportGuard) -> None:
        if not any(existing is guard for existing in self.bindings):
            self.bindings.append(guard)


@attrs.define(slots=True)
class _PendingDelivery:
    """One unacked delivery bound to the connection generation it was read on."""

    queue: str
    raw: AbstractIncomingMessage
    connection_generation: _RMQGeneration | None
    pending_generation: int
    published: bool = False
    publishing: bool = False


_PURGING: ContextVar[_RMQGeneration | None] = ContextVar("forze_rmq_purging", default=None)


@final
@attrs.define(slots=True)
class RabbitMQClient(RabbitMQClientPort):
    __connection: AbstractRobustConnection | None = attrs.field(default=None, init=False)
    __config: RabbitMQConfig = attrs.field(factory=RabbitMQConfig, init=False)

    __channel_scope: ContextScopedResource[AbstractChannel] = attrs.field(
        factory=lambda: ContextScopedResource[AbstractChannel]("rabbitmq_channel"),
        init=False,
    )

    __pending: dict[str, _PendingDelivery] = attrs.field(
        factory=dict,
        init=False,
    )
    __pending_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False)
    __pending_channel: AbstractChannel | None = attrs.field(
        default=None,
        init=False,
    )
    __pending_channel_lock: asyncio.Lock = attrs.field(
        factory=asyncio.Lock,
        init=False,
    )
    __pending_generation: int = attrs.field(default=0, init=False)
    """Bumped every time the active pending channel is replaced or its generation ends.

    A reader captures the generation with the channel it reads on, and registration
    refuses a delivery whose generation is stale. Without it, a reader still draining
    deliveries from a channel that died mid-iteration would register their tags *after*
    the reopen purge cleared the map, re-seeding exactly the dead tags the purge exists
    to remove — and those tags can never be acked.
    """

    __pending_watermark_warned: bool = attrs.field(default=False, init=False)
    __dead_letter_ready: bool = attrs.field(default=False, init=False)
    __poison_drop_warned_queues: set[str] = attrs.field(factory=set, init=False)
    """Queues already warned about the destructive default poison posture (once per run)."""
    __generations: list[_RMQGeneration] = attrs.field(factory=list, init=False)
    __active: _RMQGeneration | None = attrs.field(default=None, init=False)
    __lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    __background_drain_task: asyncio.Task[None] | None = attrs.field(
        default=None,
        init=False,
    )
    __teardown_active: bool = attrs.field(default=False, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    __ca_file: str | None = attrs.field(default=None, init=False)
    """The policy CA file the open connection's context was built with, if any."""
    __context: ssl.SSLContext | None = attrs.field(default=None, init=False)
    """The context the open connection's handshakes run on, where forze built it."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""

    # ....................... #
    # Lifecycle

    async def initialize(
        self,
        dsn: str | SecretStr,
        *,
        config: RabbitMQConfig = RabbitMQConfig(),
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_rabbitmq:RabbitMQClient",
    ) -> None:
        """Open the robust connection, once; later calls open nothing.

        The leg is admitted before anything connects. Where the policy asks for a CA file or a
        TLS 1.3 floor and an ``amqps`` URL sets no TLS option, the connection runs on the
        policy's context.

        :param dsn: An ``amqp://`` or ``amqps://`` URL.
        :param config: Connection configuration.
        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the leg the client opened, and the call raises
            where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg; or when *dsn* does not parse, without its text.
        """

        opened = False

        async def setup() -> None:
            nonlocal opened
            # Normalize deliveries seeded directly on the client before the active
            # generation can change; they belong to the generation they were read on.
            async with self.__pending_lock:
                self.__normalize_pending_locked()

            resolved_dsn = dsn.get_secret_value() if isinstance(dsn, SecretStr) else dsn
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            policy = guard.policy_for(transport_target)
            leg = transport.leg(resolved_dsn, target=transport_target, policy=policy)
            context = transport.context(resolved_dsn, policy)
            generation = _RMQGeneration(guard=guard)
            generation.bind(guard)
            self.__attach_ledger(generation)
            self.__generations.append(generation)
            connection: AbstractRobustConnection | None = None

            try:
                guard.admit(leg, owner=generation, context=context)
                connection = await connect_robust(
                    _with_heartbeat(resolved_dsn, config.heartbeat),
                    timeout=config.connect_timeout.total_seconds(),
                    ssl_context=context,
                )
                generation.connection = connection
                self.__register_connection_handle(generation, connection)
                self.__pending_generation += 1
                generation.pending_generation = self.__pending_generation
                await self.__purge_generation(generation)

            except BaseException:
                generation.state = _FAILED

                if connection is not None:
                    generation.connection = None
                    handle = self.__register_connection_handle(generation, connection)
                    generation.ledger.attempt(handle)
                else:
                    self.__finalize_closed_generations()

                raise

            generation.state = _READY
            self.__active = generation
            self.__leg, self.__ca_file, self.__context, self.__guard = (
                leg,
                guard.policy.ca_file,
                context,
                guard,
            )
            self.__config = config
            self.__connection = connection
            self.__pending_channel = generation.pending_channel
            opened = True
            logger.trace("RabbitMQ connection opened")

        await self.__lifecycle.initialize(setup, ready=self.__is_connection_ready)

        # Opened by an earlier call: a guard this one brings judges the open leg too.
        if (
            not opened
            and transport_guard is not None
            and self.__leg is not None
            and self.__active is not None
        ):
            anchored = transport_guard.policy.ca_file == self.__ca_file
            leg = attrs.evolve(
                self.__leg,
                target=transport_target,
                accepts_context=self.__leg.accepts_context and anchored,
            )
            previous = self.__guard
            generation = self.__active

            with previous.changing(transport_guard):
                transport_guard.check(leg)
                generation.bind(transport_guard)
                transport_guard.admit(leg, owner=generation, context=self.__context)

            self.__guard = transport_guard
            generation.guard = transport_guard

    # ....................... #

    async def close(self) -> None:
        await self.__lifecycle.close(self.__teardown)

    # ....................... #

    def __is_connection_ready(self) -> bool:
        active = self.__active

        if active is None or active.state != _READY:
            return False

        connection = self.__connection

        return (
            connection is not None and not connection.is_closed and active.connection is connection
        )

    # ....................... #

    def __require_active_generation(self) -> _RMQGeneration:
        if not self.__is_connection_ready() or self.__active is None:
            raise exc.internal("RabbitMQ client is not initialized")

        return self.__active

    # ....................... #

    def __acquire_lease(self, generation: _RMQGeneration) -> None:
        generation.leases += 1
        generation.leases_idle.clear()

    # ....................... #

    def __release_lease(self, generation: _RMQGeneration) -> None:
        generation.leases = max(0, generation.leases - 1)

        if generation.leases == 0:
            generation.leases_idle.set()
            self.__finalize_closed_generations()

    # ....................... #

    def __ensure_seeded_generation(self, *, force: bool = False) -> _RMQGeneration | None:
        """Create the generation backing resources populated directly in a test."""

        if self.__active is not None and not self.__active.seeded:
            self.__attach_ledger(self.__active)
            return self.__active

        if self.__active is not None and self.__active.seeded:
            active = self.__active
            self.__attach_ledger(active)
            active.guard = self.__guard
            active.bind(self.__guard)

            if active.connection is None and self.__connection is not None:
                active.connection = self.__connection
                self.__register_connection_handle(active, self.__connection)
            elif self.__connection is not None and active.connection is not self.__connection:
                generation = _RMQGeneration(
                    guard=self.__guard,
                    state=_READY,
                    connection=self.__connection,
                    pending_generation=self.__pending_generation,
                    seeded=True,
                )
                generation.bind(self.__guard)
                self.__attach_ledger(generation)
                self.__generations.append(generation)
                self.__active = generation
                self.__register_connection_handle(generation, self.__connection)
                active = generation

            if active.pending_channel is None and self.__pending_channel is not None:
                active.pending_channel = self.__pending_channel
                self.__register_channel_handle(active, self.__pending_channel)

            self.__normalize_pending_locked(active)
            return active

        has_state = (
            self.__connection is not None
            or self.__pending_channel is not None
            or bool(self.__pending)
        )

        if not has_state and not force:
            return None

        generation = _RMQGeneration(
            guard=self.__guard,
            state=_READY,
            connection=self.__connection,
            pending_channel=self.__pending_channel,
            pending_generation=self.__pending_generation,
            seeded=True,
        )
        generation.bind(self.__guard)
        self.__attach_ledger(generation)
        self.__generations.append(generation)
        self.__active = generation

        if self.__connection is not None:
            self.__register_connection_handle(generation, self.__connection)

        if self.__pending_channel is not None:
            self.__register_channel_handle(generation, self.__pending_channel)

        self.__normalize_pending_locked(generation)
        return generation

    # ....................... #

    def __attach_ledger(self, generation: _RMQGeneration) -> None:
        generation.ledger.on_change = self.__on_handle_change

    # ....................... #

    def __on_handle_change(self, handle: RetainedHandle) -> None:
        generation = handle.token

        self.__finalize_closed_generations()

        if (
            handle.confirmed
            and not self.__teardown_active
            and isinstance(generation, _RMQGeneration)
            and generation in self.__generations
            and generation.state in (_CLOSING, _FAILED)
            and generation.leases == 0
        ):
            self.__schedule_background_drain()

    # ....................... #

    def __schedule_background_drain(self) -> None:
        task = self.__background_drain_task

        if task is not None and not task.done():
            return

        self.__background_drain_task = asyncio.create_task(self.__background_drain())

    # ....................... #

    async def __background_drain(self) -> None:
        try:
            for generation in list(self.__generations):
                if generation.state not in (_CLOSING, _FAILED) or generation.leases > 0:
                    continue

                self.__adopt_generation_views(generation)

                try:
                    await generation.ledger.drain(
                        eligible=self.__eligible,
                        on_failure=self.__background_failure,
                    )
                except asyncio.CancelledError:
                    raise

            self.__finalize_closed_generations()

        finally:
            self.__background_drain_task = None

    # ....................... #

    def __background_failure(self, handle: RetainedHandle) -> None:
        if isinstance(handle.token, _RMQGeneration):
            handle.token.state = _FAILED

    # ....................... #

    def __track_generation_handle(
        self,
        generation: _RMQGeneration,
        resource: object,
        kind: str,
        release: Callable[[], Awaitable[bool]],
        description: str,
    ) -> RetainedHandle:
        existing = generation.ledger.get(resource)
        if existing is not None:
            return existing

        if generation.state == _CLOSED or generation not in self.__generations:
            raise RuntimeError("cannot track a RabbitMQ resource on a closed generation")

        self.__attach_ledger(generation)
        return generation.ledger.track(
            resource,
            kind,
            release,
            description=description,
        )

    # ....................... #

    @property
    def __connection_handles(self) -> list[RetainedHandle]:
        return [
            handle
            for generation in self.__generations
            for handle in generation.ledger.live("connection")
        ]

    # ....................... #

    def __register_connection_handle(
        self,
        generation: _RMQGeneration,
        connection: AbstractRobustConnection,
    ) -> RetainedHandle:
        async def release() -> bool:
            return await self.__release_connection(generation, connection)

        return self.__track_generation_handle(
            generation,
            connection,
            "connection",
            release,
            "RabbitMQ close: connection close",
        )

    # ....................... #

    async def __release_connection(
        self,
        generation: _RMQGeneration,
        connection: AbstractRobustConnection,
    ) -> bool:
        if not getattr(connection, "is_closed", False):
            try:
                await connection.close()
            except asyncio.CancelledError:
                raise
            except BaseException as e:  # pragma: no cover - close must never raise
                logger.warning("RabbitMQ close: connection close failed: %s", e)
                return False

        if generation.connection is connection:
            generation.connection = None
        if self.__connection is connection:
            self.__connection = None

        for channel_handle in generation.ledger.live("channel"):
            channel = channel_handle.resource
            if getattr(channel, "is_closed", False):
                generation.ledger.confirm(channel_handle)
                self.__clear_channel_view(generation, channel)

        has_other_handle = any(
            handle.kind in ("connection", "channel") and handle.resource is not connection
            for handle in generation.ledger.live()
        )

        if not generation.ledger.has_live("pending-purge") and not has_other_handle:
            try:
                await self.__purge_generation(generation)
            except asyncio.CancelledError:
                raise
            except BaseException as e:  # pragma: no cover - cleanup must never raise
                logger.warning("RabbitMQ close: connection cleanup failed: %s", e)
                return False

        return True

    # ....................... #

    def __register_channel_handle(
        self,
        generation: _RMQGeneration,
        channel: AbstractChannel,
    ) -> RetainedHandle:
        async def release() -> bool:
            return await self.__release_channel(generation, channel)

        return self.__track_generation_handle(
            generation,
            channel,
            "channel",
            release,
            "RabbitMQ close: channel close",
        )

    # ....................... #

    async def __release_channel(
        self,
        generation: _RMQGeneration,
        channel: AbstractChannel,
    ) -> bool:
        if not getattr(channel, "is_closed", False):
            try:
                await channel.close()
            except asyncio.CancelledError:
                raise
            except BaseException as e:
                logger.warning("RabbitMQ close: channel close failed: %s", e)
                return False

        self.__clear_channel_view(generation, channel)

        has_other_handle = any(
            handle.kind in ("connection", "channel") and handle.resource is not channel
            for handle in generation.ledger.live()
        )

        if not generation.ledger.has_live("pending-purge") and not has_other_handle:
            try:
                await self.__purge_generation(generation)
            except asyncio.CancelledError:
                raise
            except BaseException as e:  # pragma: no cover - cleanup must never raise
                logger.warning("RabbitMQ close: channel cleanup failed: %s", e)
                return False

        return True

    # ....................... #

    def __clear_channel_view(
        self,
        generation: _RMQGeneration,
        channel: object,
    ) -> None:
        if generation.pending_channel is channel:
            generation.pending_channel = None

        if generation is self.__active and self.__pending_channel is channel:
            self.__pending_channel = None

    # ....................... #

    def __ensure_purge_handle(self, generation: _RMQGeneration) -> RetainedHandle:
        async def release() -> bool:
            return await self.__release_purge(generation)

        return self.__track_generation_handle(
            generation,
            generation.purge_key,
            "pending-purge",
            release,
            "RabbitMQ close: pending cleanup",
        )

    # ....................... #

    async def __release_purge(self, generation: _RMQGeneration) -> bool:
        if any(handle.kind in ("connection", "channel") for handle in generation.ledger.live()):
            logger.warning("RabbitMQ close: pending cleanup attempted before release")
            return False

        try:
            await self.__purge_generation(generation)
        except asyncio.CancelledError:
            raise
        except BaseException as e:  # pragma: no cover - cleanup must never raise
            logger.warning("RabbitMQ close: pending cleanup failed: %s", e)
            return False

        async with self.__pending_lock:
            self.__normalize_pending_locked(generation)
            remaining = any(
                isinstance(entry, _PendingDelivery) and entry.connection_generation is generation
                for entry in self.__pending.values()
            )

        return not remaining

    # ....................... #

    async def __purge_generation(self, generation: _RMQGeneration) -> None:
        token = _PURGING.set(generation)

        try:
            await self.__clear_pending()
        finally:
            _PURGING.reset(token)

    # ....................... #

    def __normalize_pending_locked(
        self,
        generation: _RMQGeneration | None = None,
    ) -> None:
        owner = generation or self.__active
        if owner is None:
            return

        for message_id, value in list(self.__pending.items()):
            if isinstance(value, _PendingDelivery):
                continue

            queue, raw = value  # type: ignore[misc]
            self.__pending[message_id] = _PendingDelivery(
                queue=queue,
                raw=raw,
                connection_generation=owner,
                pending_generation=owner.pending_generation,
            )

        self.__sync_purge_obligations_locked()

    # ....................... #

    def __sync_purge_obligations_locked(self) -> None:
        owners: set[_RMQGeneration] = set()

        for entry in self.__pending.values():
            if isinstance(entry, _PendingDelivery) and entry.connection_generation is not None:
                owners.add(entry.connection_generation)

        for generation in list(self.__generations):
            if generation in owners:
                if generation.ledger.get(generation.purge_key) is None:
                    self.__ensure_purge_handle(generation)
                continue

            handle = generation.ledger.get(generation.purge_key)
            if handle is None:
                continue

            if handle.task is None or handle.task.done():
                generation.ledger.confirm(handle)

    # ....................... #

    async def __clear_pending(self) -> None:
        generation = _PURGING.get()

        async with self.__pending_channel_lock, self.__pending_lock:
            self.__normalize_pending_locked()

            if generation is None:
                self.__pending.clear()
            else:
                for message_id, entry in list(self.__pending.items()):
                    if entry.connection_generation is generation:
                        del self.__pending[message_id]

                if generation is self.__active:
                    self.__pending_generation += 1
                    generation.pending_generation = self.__pending_generation

            self.__pending_watermark_warned = False
            self.__sync_purge_obligations_locked()

    # ....................... #

    def __adopt_generation_views(self, generation: _RMQGeneration) -> None:
        self.__attach_ledger(generation)

        if (
            generation is self.__active
            and generation.pending_channel is None
            and self.__pending_channel is not None
        ):
            generation.pending_channel = self.__pending_channel

        if generation.connection is not None:
            self.__register_connection_handle(generation, generation.connection)

        if generation.pending_channel is not None:
            self.__register_channel_handle(generation, generation.pending_channel)

    # ....................... #

    def __eligible(self, handle: RetainedHandle) -> bool:
        if handle.kind != "pending-purge":
            return True

        generation = handle.token
        if not isinstance(generation, _RMQGeneration):
            return True

        return not any(
            other.kind in ("connection", "channel") and other is not handle
            for other in generation.ledger.live()
        )

    # ....................... #

    async def __teardown(self) -> None:
        self.__teardown_active = True
        try:
            await self.__teardown_inner()
        finally:
            self.__teardown_active = False

    async def __teardown_inner(self) -> None:
        self.__ensure_seeded_generation()
        generations = list(self.__generations)
        cancelled: asyncio.CancelledError | None = None
        failed_generations: set[_RMQGeneration] = set()
        failed_handles: set[int] = set()
        interrupted_channels: list[RetainedHandle] = []

        for generation in generations:
            self.__adopt_generation_views(generation)

        self.__normalize_pending_locked()

        for generation in generations:
            generation.state = _CLOSING

        try:
            async with self.__pending_lock:
                self.__normalize_pending_locked()
        except asyncio.CancelledError:
            self.__resolve_generation_states(generations, failed_generations)
            raise

        for generation in generations:
            try:
                await generation.leases_idle.wait()
            except asyncio.CancelledError as error:
                cancelled = error
                break

        if cancelled is not None:
            self.__resolve_generation_states(generations, failed_generations)
            raise cancelled

        def eligible(handle: RetainedHandle) -> bool:
            return id(handle) not in failed_handles and self.__eligible(handle)

        def on_failure(handle: RetainedHandle) -> None:
            failed_handles.add(id(handle))

            if handle.kind == "channel" and handle.interrupted:
                interrupted_channels.append(handle)
                return

            if isinstance(handle.token, _RMQGeneration):
                failed_generations.add(handle.token)

        try:
            if cancelled is None:
                try:
                    await self.__nack_pending_on_close()
                except asyncio.CancelledError as error:
                    cancelled = error

            if cancelled is None:
                for generation in generations:
                    try:
                        await generation.ledger.drain(
                            eligible=eligible,
                            on_failure=on_failure,
                        )
                    except asyncio.CancelledError as error:
                        cancelled = error
                        break

                    if interrupted_channels:
                        cancelled = asyncio.CancelledError()
                        break

        finally:
            self.__resolve_generation_states(generations, failed_generations)
            self.__dead_letter_ready = False
            self.__poison_drop_warned_queues.clear()
            self.__pending_watermark_warned = False

        if cancelled is not None:
            raise cancelled

    # ....................... #

    def __resolve_generation_states(
        self,
        generations: Sequence[_RMQGeneration],
        failed_generations: set[_RMQGeneration],
    ) -> None:
        for generation in generations:
            if generation in failed_generations:
                generation.state = _FAILED

        self.__finalize_closed_generations()

    # ....................... #

    def __generation_has_handles(self, generation: _RMQGeneration) -> bool:
        return generation.leases > 0 or generation.ledger.has_live()

    # ....................... #

    def __finalize_closed_generations(self) -> None:
        for generation in list(self.__generations):
            if generation.state not in (_CLOSING, _FAILED):
                continue

            if self.__generation_has_handles(generation):
                continue

            generation.state = _CLOSED

            for guard in list(generation.bindings):
                guard.forget(generation)
            self.__generations.remove(generation)

            if self.__active is generation:
                self.__active = None

    # ....................... #

    async def __nack_pending_on_close(self) -> None:
        """Best-effort requeue of the active generation's pending deliveries at close."""

        generation = self.__active

        if generation is None:
            return

        async with self.__pending_lock:
            self.__normalize_pending_locked(generation)
            entries = [
                (message_id, entry)
                for message_id, entry in self.__pending.items()
                if entry.connection_generation is generation
                and entry.pending_generation == generation.pending_generation
            ]

        if not entries:
            return

        if self.__config.redelivery_counting:
            try:
                await self.__requeue_counted_on_close(generation, entries)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(
                    "RabbitMQ close: counted requeue of pending deliveries failed "
                    "(broker redelivers after the connection drops): %s",
                    e,
                )
            return

        for message_id, entry in entries:
            if not await self.__delivery_still_live(message_id, entry):
                continue

            if entry.published:
                await self.__ack_published_entry(message_id, entry, "close")
                await self.__drop_pending_entry_if_same(message_id, entry)
                continue

            try:
                await entry.raw.nack(requeue=True)
            except asyncio.CancelledError:
                raise
            except BaseException as e:
                logger.warning(
                    "RabbitMQ close: failed to nack pending message %s "
                    "(broker redelivers it after the connection drops): %s",
                    message_id,
                    e,
                )
                continue

            await self.__drop_pending_entry_if_same(message_id, entry)

    # ....................... #

    async def __requeue_counted_on_close(
        self,
        generation: _RMQGeneration,
        entries: Sequence[tuple[str, _PendingDelivery]],
    ) -> None:
        """Counted requeue of the active generation's pending deliveries at close."""

        by_queue: dict[str, list[tuple[str, _PendingDelivery]]] = {}

        for message_id, entry in entries:
            by_queue.setdefault(entry.queue, []).append((message_id, entry))

        for queue, queue_entries in by_queue.items():
            try:
                await self.__settle_counted_entries(
                    queue,
                    queue_entries,
                    expected_generation=generation,
                )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(
                    "RabbitMQ close: counted requeue of %d pending message(s) on "
                    "queue %s failed (broker redelivers after the connection "
                    "drops): %s",
                    len(queue_entries),
                    queue,
                    e,
                )

    # ....................... #

    def __require_connection(self) -> AbstractRobustConnection:
        self.__require_active_generation()
        return self.__connection  # type: ignore[return-value]

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        try:
            generation = self.__require_active_generation()
            self.__acquire_lease(generation)

            try:
                channel = await self.__require_connection().channel()
                handle = self.__register_channel_handle(generation, channel)
                release_task: asyncio.Task[bool] | None = None

                try:
                    if generation.state != _READY or self.__active is not generation:
                        raise exc.internal("RabbitMQ client is not initialized")

                    release_task = generation.ledger.attempt(handle)

                    if not await asyncio.shield(release_task):
                        raise RuntimeError("RabbitMQ health channel close failed")

                except asyncio.CancelledError:
                    if release_task is None:
                        generation.ledger.attempt(handle)
                    raise

                except BaseException:
                    if release_task is None:
                        with suppress(asyncio.CancelledError):
                            await asyncio.shield(generation.ledger.attempt(handle))
                    raise

            finally:
                self.__release_lease(generation)

            return "ok", True
        except Exception as e:
            return str(e), False

    # ....................... #
    # Context helpers

    async def __open_channel(self) -> AbstractChannel:
        generation = self.__require_active_generation()
        self.__acquire_lease(generation)

        try:
            channel = await self.__require_connection().channel(
                publisher_confirms=self.__config.publisher_confirms
            )
            handle = self.__register_channel_handle(generation, channel)

            try:
                if self.__config.prefetch_count > 0:
                    await channel.set_qos(prefetch_count=self.__config.prefetch_count)

                if generation.state != _READY or self.__active is not generation:
                    raise exc.internal("RabbitMQ client is not initialized")

                return channel

            except asyncio.CancelledError:
                generation.ledger.attempt(handle)
                raise

            except BaseException:
                with suppress(asyncio.CancelledError):
                    await asyncio.shield(generation.ledger.attempt(handle))
                raise

        finally:
            self.__release_lease(generation)

    # ....................... #

    async def __close_channel(self, channel: AbstractChannel) -> None:
        for generation in list(self.__generations):
            handle = generation.ledger.get(channel)
            if handle is not None:
                break
        else:
            generation = None
            handle = None

        if generation is None or handle is None:
            if not channel.is_closed:
                await channel.close()
            return

        task = generation.ledger.attempt(handle)

        if not await asyncio.shield(task):
            raise RuntimeError("RabbitMQ channel close failed")

    # ....................... #

    @exc_interceptor.asynccontextmanager("rabbitmq.channel")  # type: ignore[untyped-decorator]
    @asynccontextmanager
    async def channel(self) -> AsyncGenerator[AbstractChannel]:
        async with self.__channel_scope.scope(
            self.__open_channel,
            closer=self.__close_channel,
            reusable=lambda channel: not channel.is_closed,
        ) as channel:
            yield channel

    # ....................... #
    # Message helpers

    async def __declare_queue(
        self,
        channel: AbstractChannel,
        queue: str,
    ) -> AbstractQueue:
        if self.__config.dead_letter_exchange is None:
            # Unchanged declaration (no arguments) when no poison sink is configured.
            return await channel.declare_queue(
                queue,
                durable=self.__config.queue_durable,
            )

        await self.__ensure_dead_letter(channel)
        arguments: dict[str, Any] = {"x-dead-letter-exchange": self.__config.dead_letter_exchange}

        return await channel.declare_queue(
            queue,
            durable=self.__config.queue_durable,
            arguments=arguments,
        )

    # ....................... #

    async def __ensure_dead_letter(self, channel: AbstractChannel) -> None:
        """Declare the configured DLX (fanout) + a bound durable dead-letter queue.

        A message rejected on a work queue (``nack(requeue=False)`` — an undecodable /
        schema-drift message) is dead-lettered to the DLX and lands in ``<dlx>.dlq`` rather than
        being silently discarded. Idempotent (declares are declarative).

        Declared **once per client** (guarded by ``__dead_letter_ready``): the DLX topology is
        broker-global and durable, so re-running the three declares on every work-queue
        declaration only burns round-trips. The flag is reset on teardown so a fresh connection
        re-declares. A benign race on the first burst (two callers both declaring) is harmless —
        the declares are idempotent.

        The DLQ is declared **without** retention bounds (no ``x-message-ttl`` / ``x-max-length``)
        on purpose: it exists to *retain* poison for inspection, and a bound would silently drop
        the very messages the DLX captured. Operators who need to cap it should set an explicit
        RabbitMQ policy (TTL / max-length / overflow) on ``<dlx>.dlq`` and alert on its depth.
        """

        dlx = self.__config.dead_letter_exchange

        if dlx is None or self.__dead_letter_ready:
            return

        exchange = await channel.declare_exchange(
            dlx, ExchangeType.FANOUT, durable=self.__config.queue_durable
        )
        dlq = await channel.declare_queue(
            f"{dlx}{_DLQ_SUFFIX}", durable=self.__config.queue_durable
        )
        await dlq.bind(exchange)
        self.__dead_letter_ready = True

    # ....................... #

    def __warn_poison_drop_once(self, queue: str) -> None:
        """Warn once per queue (per run) when consuming without a poison sink.

        The safe posture is double-opt-in — ``dead_letter_exchange`` and
        ``redelivery_counting`` both default off — so a default topology has the broker
        silently destroy every ``nack(requeue=False)`` poison message with no retained
        copy. Surfaced here, at consumer startup for the queue, so operators learn about
        it from a log line instead of during an incident; the default stays permissive.
        The warned set is cleared on teardown (like the DLX-ready guard) so each run
        surfaces it once per queue.
        """

        if self.__config.dead_letter_exchange is not None:
            return

        if queue in self.__poison_drop_warned_queues:
            return

        self.__poison_drop_warned_queues.add(queue)
        logger.warning(
            "RabbitMQ consumer on queue %s has no dead-letter exchange configured: "
            "the broker destroys every nack(requeue=False) poison message with no "
            "retained copy. Set RabbitMQConfig(dead_letter_exchange=...) to retain "
            "poison in <dlx>.dlq (and redelivery_counting=True so max_deliveries "
            "poison-parking can fire past the broker's redelivered ceiling).",
            queue,
        )

    # ....................... #

    @staticmethod
    def _delay_queue_name(work_queue: str, delay_ms: int) -> str:
        return f"{work_queue}{_DELAY_QUEUE_SUFFIX}.{delay_ms}"

    # ....................... #

    @staticmethod
    def _delay_queue_expires_ms(delay_ms: int) -> int:
        """Idle ``x-expires`` for the delay queue holding ``delay_ms`` messages.

        Roughly 10x the TTL, floored at one minute and capped at TTL + 24h,
        and always within the wire-level 32-bit millisecond bound. The result
        is always >= the TTL (declaration at publish time resets the idle
        timer), so a delay queue never disappears under messages still
        waiting to expire.
        """

        expires = max(
            _DELAY_QUEUE_MIN_EXPIRES_MS,
            delay_ms * _DELAY_QUEUE_EXPIRES_FACTOR,
        )
        expires = min(expires, delay_ms + _DELAY_QUEUE_MAX_EXPIRES_GRACE_MS)

        return min(expires, _RABBITMQ_MAX_EXPIRATION_MS)

    # ....................... #

    async def __ensure_delay_queue(
        self,
        channel: AbstractChannel,
        work_queue: str,
        delay_ms: int,
    ) -> str:
        """Declare the per-delay-value DLX queue and return its name.

        Delayed delivery uses one delay queue *per distinct delay value*
        (``<queue>.__forze_delay.<ms>``) declared with a queue-level
        ``x-message-ttl`` instead of per-message expirations. RabbitMQ only
        expires messages from the queue head, so mixing TTLs in a single
        delay queue lets a long delay block shorter ones behind it
        (head-of-line blocking); a uniform TTL per queue makes that
        impossible. Expired messages dead-letter through the default
        exchange back into the work queue, and ``x-expires`` lets the broker
        drop delay queues for one-off delay values once idle.

        Deliberately *not* cached: ``x-expires`` may delete an idle delay
        queue between publishes, so re-declaring on every delayed publish is
        required for correctness (it also refreshes the idle timer) and is a
        cheap idempotent operation.
        """

        delay_queue = self._delay_queue_name(work_queue, delay_ms)

        await self.__declare_queue(channel, work_queue)
        await channel.declare_queue(
            delay_queue,
            durable=self.__config.queue_durable,
            arguments={
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": work_queue,
                "x-message-ttl": delay_ms,
                "x-expires": self._delay_queue_expires_ms(delay_ms),
            },
        )

        return delay_queue

    # ....................... #

    @staticmethod
    def _resolve_enqueue_delay(
        *,
        delay: timedelta | None,
        not_before: datetime | None,
        delayed_delivery: bool,
    ) -> timedelta | None:
        resolved = resolve_delivery_delay(delay=delay, not_before=not_before)

        if resolved is None:
            return None

        if not delayed_delivery:
            raise exc.precondition(
                "RabbitMQ delayed enqueue requires delayed_delivery=True on the "
                "queue writer configuration"
            )

        milliseconds = int(resolved.total_seconds() * 1000)

        if milliseconds <= 0:
            return None

        if milliseconds > _RABBITMQ_MAX_EXPIRATION_MS:
            raise exc.precondition("RabbitMQ enqueue delay exceeds the maximum supported delay")

        return timedelta(milliseconds=milliseconds)

    # ....................... #

    async def __require_pending_channel(self) -> tuple[AbstractChannel, int]:
        """The live pending channel and the generation it belongs to.

        Callers must carry the generation through to registration: it is what tells a
        delivery read on this channel apart from one read on a channel that has since
        been replaced.
        """

        generation = self.__ensure_seeded_generation(force=True)

        if generation is None or generation is not self.__active or generation.state != _READY:
            raise exc.internal("RabbitMQ client is not initialized")

        if generation.pending_channel is None and self.__pending_channel is not None:
            generation.pending_channel = self.__pending_channel

        async with self.__pending_channel_lock:
            async with self.__pending_lock:
                self.__normalize_pending_locked(generation)

            channel = generation.pending_channel

            if channel is not None and not channel.is_closed:
                self.__register_channel_handle(generation, channel)
                self.__pending_channel = channel
                return channel, generation.pending_generation

            reopening = channel is not None or any(
                entry.connection_generation is generation
                for entry in self.__pending.values()
                if isinstance(entry, _PendingDelivery)
            )

            if channel is not None and channel.is_closed:
                old_handle = generation.ledger.get(channel)
                if old_handle is not None:
                    generation.ledger.confirm(old_handle)
                self.__clear_channel_view(generation, channel)

            channel = await self.__require_connection().channel(publisher_confirms=False)
            handle = self.__register_channel_handle(generation, channel)

            try:
                if self.__config.prefetch_count > 0:
                    await channel.set_qos(prefetch_count=self.__config.prefetch_count)

                if reopening:
                    self.__pending_generation += 1
                    generation.pending_generation = self.__pending_generation
                    await self.__purge_pending_on_reopen(generation)

                if generation.state != _READY or self.__active is not generation:
                    raise exc.internal("RabbitMQ client is not initialized")

                generation.pending_channel = channel
                self.__pending_channel = channel

                return channel, generation.pending_generation

            except asyncio.CancelledError:
                generation.ledger.attempt(handle)
                raise

            except BaseException:
                with suppress(asyncio.CancelledError):
                    await asyncio.shield(generation.ledger.attempt(handle))
                raise

    # ....................... #

    async def __purge_pending_on_reopen(self, generation: _RMQGeneration) -> None:
        """Drop this generation's pending tags after its pending channel is reopened."""

        async with self.__pending_lock:
            self.__normalize_pending_locked(generation)
            stale = [
                message_id
                for message_id, entry in self.__pending.items()
                if entry.connection_generation is generation
            ]

            for message_id in stale:
                del self.__pending[message_id]

            purged = len(stale)
            self.__pending_watermark_warned = False
            self.__sync_purge_obligations_locked()

        if purged:
            logger.warning(
                "RabbitMQ: pending channel reopened after a blip; purged %d stale delivery "
                "tag(s) — the broker will redeliver them on the new channel",
                purged,
            )

    # ....................... #

    @staticmethod
    def __extract_key(headers: Mapping[str, object] | None) -> str | None:
        if not headers:
            return None

        raw_key = headers.get(_KEY_HEADER)

        if isinstance(raw_key, bytes):
            return raw_key.decode("utf-8")

        return raw_key if isinstance(raw_key, str) else None

    # ....................... #

    @staticmethod
    def __extract_headers(
        headers: Mapping[str, object] | None,
    ) -> dict[str, str] | None:
        """Return caller-visible string headers from raw AMQP headers.

        Reserved transport keys and broker-internal ``x-*`` headers are
        excluded; only string (or UTF-8 bytes) values survive — AMQP allows
        richer types, but the port contract is string-to-string.
        """

        if not headers:
            return None

        out: dict[str, str] = {}

        for raw_key, raw_value in headers.items():
            if raw_key in _RESERVED_HEADERS or raw_key.startswith(_INTERNAL_HEADER_PREFIX):
                continue

            if isinstance(raw_value, bytes):
                try:
                    out[raw_key] = raw_value.decode("utf-8")
                except UnicodeDecodeError:
                    continue

            elif isinstance(raw_value, str):
                out[raw_key] = raw_value

        return out or None

    # ....................... #

    @staticmethod
    def __extract_delivery_count(raw: AbstractIncomingMessage) -> int:
        """Approximate deliveries of *raw* including this one.

        Best-effort: ``x-death`` entries with reason ``rejected`` count
        dead-letter redelivery cycles (DLX retry topologies), so their summed
        ``count`` + 1 is the delivery number. Without ``x-death`` history the
        broker only exposes the boolean ``redelivered`` flag, so a redelivered
        message reports ``2`` even when it was delivered more often. ``expired``
        x-death entries (the delayed-delivery DLX hop) are not deliveries and
        are ignored.
        """

        headers = raw.headers or {}

        # When redelivery counting is enabled, a client-maintained ``x-forze-delivery`` counter
        # survives ``nack(requeue=True)`` (a plain broker requeue never advances the count past the
        # ``redelivered``-flag ceiling of 2). The header records prior deliveries; +1 for this one.
        forze_delivery = headers.get(_DELIVERY_HEADER)
        if isinstance(forze_delivery, int):
            return forze_delivery + 1

        x_death = headers.get("x-death")
        rejected = 0

        if isinstance(x_death, (list, tuple)):
            for entry in x_death:  # pyright: ignore[reportUnknownVariableType]
                if not isinstance(entry, Mapping):
                    continue

                reason = entry.get("reason")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]

                if isinstance(reason, bytes):
                    reason = reason.decode("utf-8", errors="replace")

                if reason != "rejected":
                    continue

                count = entry.get("count")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]

                if isinstance(count, int):
                    rejected += count

        if rejected > 0:
            return rejected + 1

        return 2 if raw.redelivered else 1

    # ....................... #

    @staticmethod
    def __extract_timestamp(raw_timestamp: object) -> datetime | None:
        if isinstance(raw_timestamp, datetime):
            return raw_timestamp

        if isinstance(raw_timestamp, (int, float)):
            return datetime.fromtimestamp(raw_timestamp, tz=UTC)

        return None

    # ....................... #

    def __check_pending_watermark_locked(self) -> None:
        """Warn once when the pending map crosses the configured watermark.

        The threshold is :attr:`RabbitMQConfig.pending_watermark` — a soft
        cap for observability, never enforcement. Must be called with
        ``__pending_lock`` held. Re-arms once the map drains back to half
        the watermark so a long-lived process that recovers and leaks again
        warns again.
        """

        size = len(self.__pending)
        watermark = self.__config.pending_watermark

        if size > watermark:
            if not self.__pending_watermark_warned:
                self.__pending_watermark_warned = True
                logger.warning(
                    "RabbitMQ pending-delivery map exceeds %d entries (%d): "
                    "deliveries are likely leaking without ack/nack (e.g. "
                    "handler crashes between receive and ack); they stay "
                    "invisible to other consumers until this client closes",
                    watermark,
                    size,
                )
        elif size <= watermark // 2:
            self.__pending_watermark_warned = False

    # ....................... #

    def __register_pending_locked(
        self,
        queue: str,
        raw: AbstractIncomingMessage,
        owner: _RMQGeneration,
        generation: int | None = None,
    ) -> str:
        """Insert one delivery under a free id. Caller holds ``__pending_lock``."""

        base = raw.message_id or (
            f"{queue}:{raw.delivery_tag}" if raw.delivery_tag is not None else uuid4().hex
        )
        candidate = base
        suffix = 1

        while candidate in self.__pending:
            suffix += 1
            candidate = f"{base}:{suffix}"

        self.__pending[candidate] = _PendingDelivery(
            queue=queue,
            raw=raw,
            connection_generation=owner,
            pending_generation=owner.pending_generation if generation is None else generation,
        )
        self.__sync_purge_obligations_locked()

        return candidate

    # ....................... #

    async def __register_pending_batch(
        self,
        queue: str,
        raws: list[AbstractIncomingMessage],
        generation: int,
    ) -> list[str] | None:
        """Register multiple messages atomically under a single lock acquisition.

        ``None`` when *generation* is stale — the deliveries were read on a channel that
        has since been replaced, so nothing is registered and the caller drops them.
        """

        owner = self.__ensure_seeded_generation(force=True)
        async with self.__pending_lock:
            if (
                owner is None
                or owner is not self.__active
                or owner.state != _READY
                or generation != self.__pending_generation
                or generation != owner.pending_generation
            ):
                return None

            self.__normalize_pending_locked(owner)
            ids = [self.__register_pending_locked(queue, raw, owner, generation) for raw in raws]
            self.__check_pending_watermark_locked()

            return ids

    # ....................... #

    async def __next_message_id(
        self,
        queue: str,
        message: AbstractIncomingMessage,
        generation: int,
    ) -> str | None:
        """The pending id for one delivery, or ``None`` when *generation* is stale."""

        owner = self.__ensure_seeded_generation(force=True)
        async with self.__pending_lock:
            if (
                owner is None
                or owner is not self.__active
                or owner.state != _READY
                or generation != self.__pending_generation
                or generation != owner.pending_generation
            ):
                return None

            self.__normalize_pending_locked(owner)
            candidate = self.__register_pending_locked(queue, message, owner, generation)
            self.__check_pending_watermark_locked()

        return candidate

    # ....................... #

    async def __to_message(
        self,
        queue: str,
        raw: AbstractIncomingMessage,
        generation: int,
    ) -> RabbitMQQueueMessage | None:
        """The caller-visible message, or ``None`` when the delivery's channel is gone."""

        message_id = await self.__next_message_id(queue, raw, generation)

        if message_id is None:
            return None

        return RabbitMQQueueMessage(
            queue=queue,
            id=message_id,
            body=raw.body,
            type=raw.type,
            enqueued_at=self.__extract_timestamp(raw.timestamp),
            key=self.__extract_key(raw.headers),
            headers=self.__extract_headers(raw.headers),
            delivery_count=self.__extract_delivery_count(raw),
        )

    # ....................... #

    async def __to_message_batch(
        self,
        queue: str,
        raws: list[AbstractIncomingMessage],
        generation: int,
    ) -> list[RabbitMQQueueMessage]:
        message_ids = await self.__register_pending_batch(queue, raws, generation)

        if message_ids is None:
            # The pending channel was replaced while this batch was being drained, so every
            # delivery in it is unsettleable. Hand back nothing: the broker requeues them
            # for the new channel, where a fresh read registers them under live tags.
            if raws:
                logger.warning(
                    "RabbitMQ receive: discarding %d delivery(ies) on queue %s read from a "
                    "channel that was replaced mid-drain; the broker redelivers them",
                    len(raws),
                    queue,
                )

            return []

        rmq_messages: list[RabbitMQQueueMessage] = []

        for message_id, raw in zip(message_ids, raws, strict=True):
            m = RabbitMQQueueMessage(
                queue=queue,
                id=message_id,
                body=raw.body,
                type=raw.type,
                enqueued_at=self.__extract_timestamp(raw.timestamp),
                key=self.__extract_key(raw.headers),
                headers=self.__extract_headers(raw.headers),
                delivery_count=self.__extract_delivery_count(raw),
            )
            rmq_messages.append(m)

        return rmq_messages

    # ....................... #
    # Canonical queue methods

    # ``enqueue`` deliberately delegates to ``enqueue_many`` so queue
    # declaration, delay-queue routing, and expiration handling live in a
    # single publish path; a standalone rewrite would only duplicate it.
    @exc_interceptor.coroutine("rabbitmq.enqueue")  # type: ignore[untyped-decorator]
    async def enqueue(
        self,
        queue: str,
        body: bytes,
        *,
        type: str | None = None,
        key: str | None = None,
        enqueued_at: datetime | None = None,
        message_id: str | None = None,
        delay: timedelta | None = None,
        not_before: datetime | None = None,
        delayed_delivery: bool = False,
        headers: Mapping[str, str] | None = None,
    ) -> str:
        """Publish one message; see :meth:`enqueue_many` for delay semantics."""
        return (
            await self.enqueue_many(
                queue,
                [body],
                type=type,
                key=key,
                enqueued_at=enqueued_at,
                message_ids=[message_id] if message_id is not None else None,
                delay=delay,
                not_before=not_before,
                delayed_delivery=delayed_delivery,
                headers=headers,
            )
        )[0]

    # ....................... #

    @exc_interceptor.coroutine("rabbitmq.enqueue_many")  # type: ignore[untyped-decorator]
    async def enqueue_many(
        self,
        queue: str,
        bodies: Sequence[bytes],
        *,
        type: str | None = None,
        key: str | None = None,
        enqueued_at: datetime | None = None,
        message_ids: Sequence[str] | None = None,
        delay: timedelta | None = None,
        not_before: datetime | None = None,
        delayed_delivery: bool = False,
        headers: Mapping[str, str] | None = None,
        message_headers: Sequence[Mapping[str, str]] | None = None,
    ) -> list[str]:
        """Publish a batch of messages, optionally with delayed delivery.

        Caller *headers* ride the AMQP message headers verbatim; the reserved
        transport keys (``forze_key``) always win on collision.
        *message_headers*, when given, supplies one header mapping per body (its
        length must equal *bodies*); publish ``i`` carries
        ``{**(headers or {}), **message_headers[i]}`` so a single batched
        publish can give each message distinct headers (e.g. a per-message
        ``forze_event_id``). ``None`` keeps every publish on the shared
        *headers* (byte-for-byte unchanged).

        Delayed delivery uses the standard RabbitMQ per-TTL-queue pattern:
        each distinct delay value gets its own DLX queue
        (``<queue>.__forze_delay.<delay_ms>``) declared with a queue-level
        ``x-message-ttl`` equal to the delay, dead-lettering back into the
        work queue, and ``x-expires`` so one-off delay values do not
        accumulate queues forever. Because RabbitMQ only expires messages
        from the queue head, a *single* shared delay queue with per-message
        TTLs would let a long delay block shorter ones enqueued after it
        (head-of-line blocking); one uniform-TTL queue per delay value makes
        that impossible while keeping same-delay messages FIFO.
        """
        if not bodies:
            return []

        if message_ids is not None and len(message_ids) != len(bodies):
            raise exc.precondition("RabbitMQ message_ids size must match batch body size")

        if message_headers is not None and len(message_headers) != len(bodies):
            raise exc.precondition("RabbitMQ message_headers size must match batch body size")

        resolved_ids = (
            list(message_ids)
            if message_ids is not None
            else [uuid4().hex for _ in range(len(bodies))]
        )

        def __build_amqp_headers(
            base: Mapping[str, str] | None,
        ) -> dict[str, str] | None:
            # Strip reserved transport keys from caller input — only the transport sets them.
            # This must hold even when ``key`` is ``None`` (nothing is written): otherwise a
            # caller-supplied ``forze_key`` would silently set the partitioning lane.
            filtered = {k: v for k, v in base.items() if k not in _RESERVED_HEADERS} if base else {}
            built: dict[str, str] | None = filtered or None

            if key is not None:
                built = built or {}
                built[_KEY_HEADER] = key

            return built

        # Per-message effective headers (shared headers overridden by the
        # per-message entry) when message_headers is given; otherwise every
        # publish rides the shared batch-wide headers (unchanged path).
        if message_headers is not None:
            per_message_amqp_headers = [
                __build_amqp_headers({**(headers or {}), **mh}) for mh in message_headers
            ]
        else:
            per_message_amqp_headers = [__build_amqp_headers(headers)] * len(bodies)

        delivery_mode = (
            DeliveryMode.PERSISTENT
            if self.__config.persistent_messages
            else DeliveryMode.NOT_PERSISTENT
        )

        # Delay is realized via the per-delay-value DLX queue's queue-level
        # ``x-message-ttl`` (see ``__ensure_delay_queue``), not a per-message
        # ``expiration``: per-message TTLs only expire from the queue head,
        # so a long delay published first would hold shorter ones back.
        resolved_delay = self._resolve_enqueue_delay(
            delay=delay,
            not_before=not_before,
            delayed_delivery=delayed_delivery,
        )
        messages: list[Message] = []

        for body, resolved_message_id, amqp_headers in zip(
            bodies, resolved_ids, per_message_amqp_headers, strict=True
        ):
            message = Message(
                body=body,
                content_type="application/json",
                delivery_mode=delivery_mode,
                message_id=resolved_message_id,
                timestamp=enqueued_at,
                type=type,
                headers=amqp_headers,  # type: ignore[arg-type]
            )
            messages.append(message)

        async with self.channel() as channel:
            publish_queue = queue

            if resolved_delay is not None:
                delay_ms = int(resolved_delay.total_seconds() * 1000)
                publish_queue = await self.__ensure_delay_queue(channel, queue, delay_ms)
            else:
                await self.__declare_queue(channel, queue)

            await asyncio.gather(
                *(
                    channel.default_exchange.publish(
                        message,
                        routing_key=publish_queue,
                    )
                    for message in messages
                )
            )

        return resolved_ids

    # ....................... #

    @exc_interceptor.coroutine("rabbitmq.receive")  # type: ignore[untyped-decorator]
    async def receive(
        self,
        queue: str,
        *,
        limit: int | None = None,
        timeout: timedelta | None = None,
    ) -> list[RabbitMQQueueMessage]:
        """Fetch up to ``limit`` messages within a bounded wait window.

        ``timeout`` caps the **total** wait; ``None`` (or a non-positive
        value) falls back to :data:`_DEFAULT_RECEIVE_WINDOW`. The call
        returns early once ``limit`` messages arrived and otherwise
        returns whatever arrived when the window elapses (possibly none).
        """
        max_messages = 1 if limit is None else limit

        if max_messages <= 0:
            return []

        window = (
            timeout
            if timeout is not None and timeout.total_seconds() > 0
            else _DEFAULT_RECEIVE_WINDOW
        )
        raw_messages: list[AbstractIncomingMessage] = []
        owner = self.__ensure_seeded_generation(force=True)

        if owner is None or owner.state != _READY:
            raise exc.internal("RabbitMQ client is not initialized")

        self.__acquire_lease(owner)

        try:
            channel, generation = await self.__require_pending_channel()
            declared = await self.__declare_queue(channel, queue)
            self.__warn_poison_drop_once(queue)

            if owner.state != _READY or self.__active is not owner:
                return []
        finally:
            self.__release_lease(owner)

        # No iterator timeout: the ``asyncio.timeout`` bounds the whole drain
        # loop (aio_pika treats its iterator ``timeout`` as a per-``__anext__``
        # wait, not a total one). It bounds the drain only: the iterator's exit
        # cancels the consumer, and a deadline landing on that RPC makes aiormq
        # close the channel, stranding the messages already received on it.
        async with declared.iterator(no_ack=False) as it:
            with suppress(TimeoutError):
                async with asyncio.timeout(window.total_seconds()):
                    async for raw in it:
                        raw_messages.append(raw)

                        if len(raw_messages) >= max_messages:
                            break

        return await self.__to_message_batch(queue, raw_messages, generation)

    # ....................... #

    @exc_interceptor.asyncgenerator("rabbitmq.consume")  # type: ignore[untyped-decorator]
    async def consume(
        self,
        queue: str,
        *,
        timeout: timedelta | None = None,
    ) -> AsyncGenerator[RabbitMQQueueMessage]:
        """Yield messages continuously from ``queue``.

        ``timeout`` is an **idle** timeout: ``None`` (or a non-positive
        value) consumes forever, yielding messages as they arrive; a finite
        value stops the generator cleanly (no error) once no message has
        arrived for that duration. Each message resets the idle window.
        """
        idle_seconds = (
            timeout.total_seconds() if timeout is not None and timeout.total_seconds() > 0 else None
        )
        owner = self.__ensure_seeded_generation(force=True)

        if owner is None or owner.state != _READY:
            raise exc.internal("RabbitMQ client is not initialized")

        self.__acquire_lease(owner)

        try:
            channel, generation = await self.__require_pending_channel()
            declared = await self.__declare_queue(channel, queue)
            self.__warn_poison_drop_once(queue)

            if owner.state != _READY or self.__active is not owner:
                return
        finally:
            self.__release_lease(owner)

        # aio_pika applies ``timeout`` per ``__anext__`` wait, which matches
        # idle-timeout semantics; ``None`` waits unbounded (consume forever).
        async with declared.iterator(timeout=idle_seconds, no_ack=False) as it:
            while True:
                try:
                    raw = await it.__anext__()

                except (StopAsyncIteration, TimeoutError):
                    return

                message = await self.__to_message(queue, raw, generation)

                # ``None`` means the pending channel was replaced while this iterator was
                # draining, so the delivery belongs to a dead channel: it can never be
                # acked, and the broker has already requeued it for the new one. Skipping
                # it here is what keeps the caller from processing work it cannot settle.
                if message is None:
                    return

                yield message

    # ....................... #

    async def __pending_by_ids(
        self,
        queue: str,
        ids: Sequence[str],
    ) -> list[tuple[str, _PendingDelivery]]:
        self.__ensure_seeded_generation(force=True)
        async with self.__pending_lock:
            self.__normalize_pending_locked()
            out: list[tuple[str, _PendingDelivery]] = []

            for message_id in ids:
                entry = self.__pending.get(message_id)

                if not isinstance(entry, _PendingDelivery):
                    continue

                if entry.queue != queue:
                    continue

                out.append((message_id, entry))

            return out

    # ....................... #

    def __delivery_still_live_locked(
        self,
        message_id: str,
        entry: _PendingDelivery,
    ) -> bool:
        if self.__pending.get(message_id) is not entry:
            return False

        owner = entry.connection_generation

        if owner is None or owner is not self.__active:
            return False

        if owner.state not in (_READY, _CLOSING):
            return False

        return entry.pending_generation == owner.pending_generation

    # ....................... #

    async def __delivery_still_live(
        self,
        message_id: str,
        entry: _PendingDelivery,
    ) -> bool:
        async with self.__pending_lock:
            self.__normalize_pending_locked()
            return self.__delivery_still_live_locked(message_id, entry)

    # ....................... #

    async def __ack_published_entry(
        self,
        message_id: str,
        entry: _PendingDelivery,
        context: str,
    ) -> None:
        try:
            await entry.raw.ack()
        except asyncio.CancelledError:
            raise
        except BaseException as e:
            logger.warning(
                "RabbitMQ %s: failed to ack published original message %s on queue %s; "
                "the copy is already queued, so the original may redeliver as a duplicate: %s",
                context,
                message_id,
                entry.queue,
                e,
            )

    # ....................... #

    async def __drop_pending_entry_if_same(
        self,
        message_id: str,
        entry: _PendingDelivery,
    ) -> bool:
        async with self.__pending_lock:
            if self.__pending.get(message_id) is not entry:
                return False

            del self.__pending[message_id]
            self.__check_pending_watermark_locked()
            self.__sync_purge_obligations_locked()
            return True

    # ....................... #

    @exc_interceptor.coroutine("rabbitmq.ack")  # type: ignore[untyped-decorator]
    async def ack(self, queue: str, ids: Sequence[str]) -> int:
        if not ids:
            return 0

        messages = await self.__pending_by_ids(queue, ids)
        live = [
            (message_id, entry)
            for message_id, entry in messages
            if await self.__delivery_still_live(message_id, entry)
        ]

        if not live:
            return 0

        results = await asyncio.gather(
            *(entry.raw.ack() for _, entry in live),
            return_exceptions=True,
        )
        disposed = 0

        for (message_id, entry), result in zip(live, results, strict=True):
            if isinstance(result, BaseException):
                logger.warning(
                    "RabbitMQ ack: failed to ack message %s on queue %s: %s",
                    message_id,
                    queue,
                    result,
                )

                if not entry.published:
                    continue

            if await self.__drop_pending_entry_if_same(message_id, entry):
                disposed += 1

        return disposed

    # ....................... #

    @exc_interceptor.coroutine("rabbitmq.nack")  # type: ignore[untyped-decorator]
    async def nack(
        self,
        queue: str,
        ids: Sequence[str],
        *,
        requeue: bool = True,
        count: bool = True,
    ) -> int:
        if not ids:
            return 0

        messages = await self.__pending_by_ids(queue, ids)
        live = [
            (message_id, entry)
            for message_id, entry in messages
            if await self.__delivery_still_live(message_id, entry)
        ]

        if not live:
            return 0

        if not requeue:
            results = await asyncio.gather(
                *(entry.raw.nack(requeue=False) for _, entry in live),
                return_exceptions=True,
            )
            disposed = 0

            for (message_id, entry), result in zip(live, results, strict=True):
                if isinstance(result, BaseException):
                    logger.warning(
                        "RabbitMQ nack: failed to terminal-nack message %s on queue %s; "
                        "keeping it pending for retry: %s",
                        message_id,
                        queue,
                        result,
                    )
                    continue

                if await self.__drop_pending_entry_if_same(message_id, entry):
                    disposed += 1

            return disposed

        if count and self.__config.redelivery_counting:
            disposed_ids = await self.__settle_counted_entries(
                queue,
                live,
                expected_generation=self.__active,
            )
            return len(disposed_ids)

        disposed = 0

        for message_id, entry in live:
            if entry.published:
                await self.__ack_published_entry(message_id, entry, "nack")

                if await self.__drop_pending_entry_if_same(message_id, entry):
                    disposed += 1
                continue

            try:
                await entry.raw.nack(requeue=requeue)
            except asyncio.CancelledError:
                raise
            except BaseException as e:
                logger.warning(
                    "RabbitMQ nack: failed to nack message %s on queue %s (requeue=%s); "
                    "keeping it pending for retry: %s",
                    message_id,
                    queue,
                    requeue,
                    e,
                )
                continue

            if await self.__drop_pending_entry_if_same(message_id, entry):
                disposed += 1

        return disposed

    # ....................... #

    async def __settle_counted_entries(
        self,
        queue: str,
        entries: Sequence[tuple[str, _PendingDelivery]],
        *,
        expected_generation: _RMQGeneration | None = None,
    ) -> list[str]:
        disposed: list[str] = []
        published = [(message_id, entry) for message_id, entry in entries if entry.published]
        fresh = [(message_id, entry) for message_id, entry in entries if not entry.published]

        for message_id, entry in published:
            if expected_generation is not None and (
                entry.connection_generation is not expected_generation
            ):
                continue

            if not await self.__delivery_still_live(message_id, entry):
                continue

            await self.__ack_published_entry(message_id, entry, "counted requeue")

            if await self.__drop_pending_entry_if_same(message_id, entry):
                disposed.append(message_id)

        claimed: list[tuple[str, _PendingDelivery]] = []

        async with self.__pending_lock:
            self.__normalize_pending_locked()

            for message_id, entry in fresh:
                if expected_generation is not None and (
                    entry.connection_generation is not expected_generation
                ):
                    continue

                if not self.__delivery_still_live_locked(message_id, entry):
                    continue

                if entry.published or entry.publishing:
                    continue

                entry.publishing = True
                claimed.append((message_id, entry))

        if not claimed:
            return disposed

        raw_to_entry = {id(entry.raw): (message_id, entry) for message_id, entry in claimed}

        def on_published(raw: AbstractIncomingMessage) -> None:
            record = raw_to_entry.get(id(raw))

            if record is None:
                return

            _, entry = record
            entry.published = True
            entry.publishing = False

        async def validate(raw: AbstractIncomingMessage) -> bool:
            record = raw_to_entry.get(id(raw))

            if record is None:
                return False

            message_id, entry = record
            return await self.__delivery_still_live(message_id, entry)

        owner = claimed[0][1].connection_generation
        connection = owner.connection if owner is not None else None

        if connection is not None and not hasattr(connection, "channel"):
            connection = None

        try:
            outcomes = await self.__requeue_counted(
                queue,
                [entry.raw for _, entry in claimed],
                on_published=on_published,
                connection=connection,
                validate=validate,
                owner=owner,
            )
        except asyncio.CancelledError:
            async with self.__pending_lock:
                for _, entry in claimed:
                    if not entry.published:
                        entry.publishing = False
            raise
        except BaseException:
            async with self.__pending_lock:
                for _, entry in claimed:
                    if not entry.published:
                        entry.publishing = False
            raise

        async with self.__pending_lock:
            for (_, entry), outcome in zip(claimed, outcomes, strict=True):
                if outcome:
                    entry.published = True
                entry.publishing = False

        for (message_id, entry), outcome in zip(claimed, outcomes, strict=True):
            if not outcome and not entry.published:
                continue

            if await self.__drop_pending_entry_if_same(message_id, entry):
                disposed.append(message_id)

        return disposed

    # ....................... #

    async def __requeue_counted(
        self,
        queue: str,
        raws: Sequence[AbstractIncomingMessage],
        *,
        on_published: Callable[[AbstractIncomingMessage], None] | None = None,
        connection: AbstractRobustConnection | None = None,
        validate: Callable[[AbstractIncomingMessage], Awaitable[bool]] | None = None,
        owner: _RMQGeneration | None = None,
    ) -> list[bool]:
        """Requeue by republishing each message with an incremented ``x-forze-delivery`` header,
        then ack the original — so the delivery count survives the requeue (making
        ``max_deliveries`` parking reachable). Publish-then-ack preserves at-least-once: a crash in
        the window redelivers the original *and* the republished copy, which consumer inbox dedup
        collapses (the message id is preserved). Moves the message to the queue tail.

        A per-message republish failure is isolated, not fatal to the batch: only the originals
        whose copy actually reached the broker are acked. An original whose republish failed is
        left **unacked** so the broker redelivers it (acking it would drop the message — the copy
        never landed); a duplicate from a partially-published batch is collapsed by inbox dedup.

        :returns: Per-message republish outcome, aligned to *raws*. Keyed on the *publish*, not
            the follow-up ack: once the copy is on the broker the requeue has happened, and a
            failed ack only yields a duplicate that inbox dedup collapses. A ``False`` entry is
            a message still sitting unacked with no copy published, so the caller must keep it
            pending rather than report it requeued.
        """

        delivery_mode = (
            DeliveryMode.PERSISTENT
            if self.__config.persistent_messages
            else DeliveryMode.NOT_PERSISTENT
        )

        republished: list[AbstractIncomingMessage] = []
        outcomes: list[bool] = []

        if connection is None:
            channel_context = self.channel()

            async with channel_context as channel:
                await self.__declare_queue(channel, queue)

                for raw in raws:
                    await self.__publish_counted(
                        channel,
                        queue,
                        raw,
                        delivery_mode,
                        outcomes,
                        republished,
                        on_published,
                        validate,
                    )
        else:
            channel = await connection.channel(publisher_confirms=self.__config.publisher_confirms)
            channel_owner = owner

            if channel_owner is not None and (
                channel_owner.state == _CLOSED or channel_owner not in self.__generations
            ):
                channel_owner = None

            if channel_owner is not None:
                handle: RetainedHandle | None = self.__register_channel_handle(
                    channel_owner,
                    channel,
                )
            else:
                handle = None

            cancelled = False

            try:
                if self.__config.prefetch_count > 0:
                    await channel.set_qos(prefetch_count=self.__config.prefetch_count)

                await self.__declare_queue(channel, queue)

                for raw in raws:
                    await self.__publish_counted(
                        channel,
                        queue,
                        raw,
                        delivery_mode,
                        outcomes,
                        republished,
                        on_published,
                        validate,
                    )
            except asyncio.CancelledError:
                cancelled = True
                raise
            finally:
                if handle is not None and channel_owner is not None:
                    task = channel_owner.ledger.attempt(handle)

                    if not cancelled:
                        released = await asyncio.shield(task)

                        if not released:
                            raise RuntimeError("RabbitMQ counted channel close failed")

                elif not channel.is_closed:
                    await channel.close()

        if republished:
            results = await asyncio.gather(
                *(raw.ack() for raw in republished), return_exceptions=True
            )

            for raw, result in zip(republished, results, strict=True):
                if isinstance(result, BaseException):
                    logger.warning(
                        "RabbitMQ counted requeue: failed to ack original message %s "
                        "on queue %s: %s",
                        raw.message_id,
                        queue,
                        result,
                    )

        return outcomes

    # ....................... #

    async def __publish_counted(
        self,
        channel: Any,
        queue: str,
        raw: AbstractIncomingMessage,
        delivery_mode: DeliveryMode,
        outcomes: list[bool],
        republished: list[AbstractIncomingMessage],
        on_published: Callable[[AbstractIncomingMessage], None] | None,
        validate: Callable[[AbstractIncomingMessage], Awaitable[bool]] | None,
    ) -> None:
        if validate is not None and not await validate(raw):
            outcomes.append(False)
            return

        try:
            await channel.default_exchange.publish(
                self.__with_incremented_delivery(raw, delivery_mode),
                routing_key=queue,
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(
                "RabbitMQ counted requeue: republish failed for message %s on queue %s; "
                "leaving it unacked for broker redelivery: %s",
                raw.message_id,
                queue,
                e,
            )
            outcomes.append(False)
            return

        if on_published is not None:
            on_published(raw)

        republished.append(raw)
        outcomes.append(True)

    @staticmethod
    def __with_incremented_delivery(
        raw: AbstractIncomingMessage, delivery_mode: DeliveryMode
    ) -> Message:
        headers = dict(raw.headers or {})
        prior = headers.get(_DELIVERY_HEADER)
        headers[_DELIVERY_HEADER] = (prior + 1) if isinstance(prior, int) else 1

        return Message(
            body=raw.body,
            # Carry the full AMQP property set across the republish — otherwise a counted retry
            # would strip expiration (message TTL stops applying), priority, and the RPC-routing
            # fields (correlation_id / reply_to), silently breaking TTLs and reply correlation.
            content_type=raw.content_type or "application/json",
            content_encoding=raw.content_encoding,
            delivery_mode=delivery_mode,
            priority=raw.priority,
            correlation_id=raw.correlation_id,
            reply_to=raw.reply_to,
            expiration=raw.expiration,
            message_id=raw.message_id,  # preserved so consumer inbox dedup still collapses copies
            timestamp=raw.timestamp,
            type=raw.type,
            user_id=raw.user_id,
            app_id=raw.app_id,
            headers=headers,  # type: ignore[arg-type]
        )
