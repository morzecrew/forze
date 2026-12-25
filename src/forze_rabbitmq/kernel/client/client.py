from pydantic import SecretStr

from forze_rabbitmq._compat import require_rabbitmq

require_rabbitmq()

# ....................... #

import asyncio
import ssl
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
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
from forze.base.primitives import ContextScopedResource, GuardedLifecycle, uuid4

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


@final
@attrs.define(slots=True)
class RabbitMQClient(RabbitMQClientPort):
    __connection: AbstractRobustConnection | None = attrs.field(default=None, init=False)
    __config: RabbitMQConfig = attrs.field(factory=RabbitMQConfig, init=False)

    __channel_scope: ContextScopedResource[AbstractChannel] = attrs.field(
        factory=lambda: ContextScopedResource[AbstractChannel]("rabbitmq_channel"),
        init=False,
    )

    __pending: dict[str, tuple[str, AbstractIncomingMessage]] = attrs.field(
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
    """Bumped every time the pending channel is replaced.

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
    __connection_close: tuple[AbstractRobustConnection, asyncio.Task[bool]] | None = attrs.field(
        default=None, init=False
    )
    __older_connection_closes: list[tuple[AbstractRobustConnection, asyncio.Task[bool]]] = (
        attrs.field(factory=list, init=False)
    )
    __close_requeued: dict[int, AbstractIncomingMessage] = attrs.field(factory=dict, init=False)
    __retired_guards: list[TransportGuard] = attrs.field(factory=list, init=False)
    __admission_epoch: int = attrs.field(default=0, init=False)
    __guard_forgotten_epoch: int | None = attrs.field(default=None, init=False)
    __deferred_guard_forget: tuple[TransportGuard, int, asyncio.Task[bool]] | None = attrs.field(
        default=None, init=False
    )
    __lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    __ca_file: str | None = attrs.field(default=None, init=False)
    """The policy CA file the open connection's context was built with, if any."""
    __context: ssl.SSLContext | None = attrs.field(default=None, init=False)
    """The context the open connection's handshakes run on, where forze built it."""
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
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
            previous_guard = self.__guard
            previous_epoch = self.__admission_epoch
            resolved_dsn = dsn.get_secret_value() if isinstance(dsn, SecretStr) else dsn
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            policy = guard.policy_for(transport_target)
            leg = transport.leg(resolved_dsn, target=transport_target, policy=policy)
            context = transport.context(resolved_dsn, policy)
            opened_connection: AbstractRobustConnection | None = None

            try:
                guard.admit(leg, owner=id(self), context=context)
                self.__admission_epoch += 1
                self.__leg, self.__ca_file, self.__context, self.__guard = (
                    leg,
                    guard.policy.ca_file,
                    context,
                    guard,
                )
                opened = True
                self.__config = config
                connection = await connect_robust(
                    _with_heartbeat(resolved_dsn, config.heartbeat),
                    timeout=config.connect_timeout.total_seconds(),
                    ssl_context=context,
                )
                opened_connection = connection
                await self.__clear_pending()
                self.__connection = connection
                if (
                    previous_guard is not guard
                    and previous_guard.evidence is not guard.evidence
                    and not any(previous_guard is retired for retired in self.__retired_guards)
                ):
                    self.__retired_guards.append(previous_guard)
                self.__forget_retired_guards()

            except BaseException:
                release_task: asyncio.Task[bool] | None = None

                if opened_connection is not None:
                    release_task = self.__start_connection_close_task(opened_connection)
                    self.__older_connection_closes.append((opened_connection, release_task))

                self.__guard = previous_guard
                self.__admission_epoch = previous_epoch

                existing = self.__deferred_guard_forget
                keep_existing = (
                    existing is not None
                    and existing[0] is guard
                    and not self.__task_confirmed(existing[2])
                )

                if release_task is not None:
                    if guard is previous_guard:
                        if not keep_existing:
                            self.__deferred_guard_forget = (
                                guard,
                                previous_epoch,
                                release_task,
                            )
                    elif not any(guard is retired for retired in self.__retired_guards):
                        self.__retired_guards.append(guard)

                    self.__forget_retired_guards()
                elif guard is previous_guard or getattr(guard, "evidence", None) is getattr(
                    previous_guard, "evidence", None
                ):
                    pending = self.__first_pending_release_task()

                    if pending is not None:
                        if guard is previous_guard:
                            if not keep_existing:
                                self.__deferred_guard_forget = (
                                    guard,
                                    previous_epoch,
                                    pending,
                                )
                        elif not any(guard is retired for retired in self.__retired_guards):
                            self.__retired_guards.append(guard)

                        self.__forget_retired_guards()
                    else:
                        guard.forget(id(self))

                        if guard is previous_guard:
                            self.__guard_forgotten_epoch = previous_epoch
                else:
                    guard.forget(id(self))

                raise

            logger.trace("RabbitMQ connection opened")

        await self.__lifecycle.initialize(
            setup,
            ready=self.__is_connection_ready,
        )

        # Opened by an earlier call: a guard this one brings judges the open leg too.
        if not opened and transport_guard is not None and self.__leg is not None:
            # A probe under this guard trusts its policy's CA file, not the one the open client's
            # context was built with, so it measures that client only where the two agree.
            anchored = transport_guard.policy.ca_file == self.__ca_file
            leg = attrs.evolve(
                self.__leg,
                target=transport_target,
                accepts_context=self.__leg.accepts_context and anchored,
            )
            previous = self.__guard

            with previous.changing(transport_guard):
                transport_guard.check(leg)

                if transport_guard is not previous:
                    previous.forget(id(self))

                transport_guard.admit(leg, owner=id(self), context=self.__context)
                self.__admission_epoch += 1
            self.__guard = transport_guard

    # ....................... #

    async def close(self) -> None:
        await self.__lifecycle.close(self.__teardown)

    # ....................... #

    def __is_connection_ready(self) -> bool:
        connection = self.__connection

        if connection is None or connection.is_closed:
            return False

        retained = self.__connection_close

        return retained is None or retained[0] is not connection

    # ....................... #

    @staticmethod
    def __task_confirmed(task: asyncio.Task[bool]) -> bool:
        return task.done() and not task.cancelled() and task.exception() is None and task.result()

    # ....................... #

    def __connection_releases_confirmed(self) -> bool:
        retained = self.__connection_close

        if retained is not None and not self.__task_confirmed(retained[1]):
            return False

        deferred = self.__deferred_guard_forget

        if deferred is not None and not self.__task_confirmed(deferred[2]):
            return False

        return all(self.__task_confirmed(task) for _, task in self.__older_connection_closes)

    # ....................... #

    def __first_pending_release_task(self) -> asyncio.Task[bool] | None:
        retained = self.__connection_close

        if retained is not None and not self.__task_confirmed(retained[1]):
            return retained[1]

        deferred = self.__deferred_guard_forget

        if deferred is not None and not self.__task_confirmed(deferred[2]):
            return deferred[2]

        for _, task in self.__older_connection_closes:
            if not self.__task_confirmed(task):
                return task

        return None

    # ....................... #

    def __replace_deferred_task(
        self,
        old_task: asyncio.Task[bool],
        new_task: asyncio.Task[bool],
    ) -> None:
        deferred = self.__deferred_guard_forget

        if deferred is not None and deferred[2] is old_task:
            self.__deferred_guard_forget = (deferred[0], deferred[1], new_task)

    # ....................... #

    def __forget_retired_guards(self) -> None:
        if not self.__connection_releases_confirmed():
            return

        active_evidence = getattr(self.__guard, "evidence", None)
        retired = self.__retired_guards
        self.__retired_guards = []
        for guard in retired:
            evidence = getattr(guard, "evidence", None)

            if evidence is not None and active_evidence is not None and evidence is active_evidence:
                continue

            guard.forget(id(self))

    # ....................... #

    def __forget_deferred_guard(self) -> None:
        deferred = self.__deferred_guard_forget

        if deferred is None:
            return

        guard, epoch, task = deferred

        if not self.__task_confirmed(task) or not self.__connection_releases_confirmed():
            return

        if epoch != self.__admission_epoch:
            self.__deferred_guard_forget = None
            return

        if self.__is_connection_ready():
            return

        self.__deferred_guard_forget = None

        guard.forget(id(self))
        self.__guard_forgotten_epoch = epoch
        self.__forget_retired_guards()

    # ....................... #

    def __on_connection_close_done(self) -> None:
        self.__forget_deferred_guard()
        self.__forget_retired_guards()

    # ....................... #

    def __start_connection_close_task(
        self,
        connection: AbstractRobustConnection,
    ) -> asyncio.Task[bool]:
        async def close_connection() -> bool:
            try:
                await connection.close()
            except asyncio.CancelledError:
                logger.warning("RabbitMQ close: connection close was interrupted")
                return False
            except BaseException as e:  # pragma: no cover - close must never raise
                logger.warning("RabbitMQ close: connection close failed: %s", e)
                return False

            return True

        task = asyncio.create_task(close_connection())
        task.add_done_callback(lambda _task: self.__on_connection_close_done())

        return task

    # ....................... #

    def __ensure_connection_close_task(
        self,
        connection: AbstractRobustConnection,
    ) -> asyncio.Task[bool]:
        retained = self.__connection_close
        old_task: asyncio.Task[bool] | None = None

        if retained is not None:
            if retained[0] is connection:
                task = retained[1]

                if not task.done() or self.__task_confirmed(task):
                    return task

                old_task = task
            elif not self.__task_confirmed(retained[1]) and not any(
                stored is retained[0] for stored, _ in self.__older_connection_closes
            ):
                self.__older_connection_closes.append(retained)

            self.__connection_close = None

        task = self.__start_connection_close_task(connection)
        self.__connection_close = (connection, task)

        if old_task is not None:
            self.__replace_deferred_task(old_task, task)

        return task

    # ....................... #

    async def __clear_pending(self) -> None:
        async with self.__pending_channel_lock:
            async with self.__pending_lock:
                self.__pending_generation += 1
                self.__pending.clear()
                self.__close_requeued.clear()
                self.__pending_watermark_warned = False
            self.__pending_channel = None

    # ....................... #

    async def __clear_pending_confirmed(self) -> bool:
        await self.__clear_pending()
        return True

    # ....................... #

    async def __teardown(self) -> None:
        cancelled: asyncio.CancelledError | None = None
        forget = False
        failed = False
        clear_task: asyncio.Task[bool] | None = None
        try:
            # Return unacked deliveries to the broker *before* tearing the
            # channel down: nack(requeue=True) makes them redeliverable
            # immediately instead of only after the broker notices the
            # connection drop. Best-effort — close() must never raise.
            try:
                await self.__nack_pending_on_close()
            except asyncio.CancelledError as error:
                cancelled = error

            pending_channel_failed = False

            if cancelled is None:
                try:
                    if self.__pending_channel is not None and not self.__pending_channel.is_closed:
                        await self.__pending_channel.close()
                except asyncio.CancelledError as error:
                    cancelled = error
                except Exception as e:
                    pending_channel_failed = True
                    logger.warning("RabbitMQ close: pending channel close failed: %s", e)
                else:
                    self.__pending_channel = None

            if cancelled is None:
                connection = self.__connection
                retained = self.__connection_close

                if retained is not None and retained[0] is not connection:
                    self.__connection_close = None

                    if not any(
                        stored is retained[0] for stored, _ in self.__older_connection_closes
                    ):
                        self.__older_connection_closes.append(retained)

                while self.__older_connection_closes and cancelled is None and not failed:
                    old_connection, old_task = self.__older_connection_closes[0]
                    old_close_task = old_task

                    if self.__task_confirmed(old_close_task):
                        self.__older_connection_closes.pop(0)
                        continue

                    if old_close_task.done():
                        old_close_task = self.__start_connection_close_task(old_connection)
                        self.__older_connection_closes[0] = (old_connection, old_close_task)
                        self.__replace_deferred_task(old_task, old_close_task)

                    try:
                        released = await asyncio.shield(old_close_task)
                    except asyncio.CancelledError as error:
                        cancelled = error
                        break
                    else:
                        if released:
                            self.__older_connection_closes.pop(0)
                            continue

                        failed = True
                        self.__older_connection_closes[0] = (old_connection, old_close_task)
                        break

                if cancelled is None and not failed:
                    retained = self.__connection_close
                    task: asyncio.Task[bool] | None = None

                    if connection is not None and (
                        (retained is not None and retained[0] is connection)
                        or not connection.is_closed
                    ):
                        task = self.__ensure_connection_close_task(connection)

                    if task is not None:
                        try:
                            released = await asyncio.shield(task)
                        except asyncio.CancelledError as error:
                            cancelled = error
                        else:
                            if released:
                                self.__connection_close = None
                            else:
                                failed = True

                    if cancelled is None and not failed:
                        if connection is None and pending_channel_failed:
                            failed = True
                        else:
                            self.__connection = None
                            clear_task = asyncio.create_task(self.__clear_pending_confirmed())
                            try:
                                await asyncio.shield(clear_task)
                            except asyncio.CancelledError as error:
                                cancelled = error

                                if self.__guard_forgotten_epoch != self.__admission_epoch:
                                    self.__deferred_guard_forget = (
                                        self.__guard,
                                        self.__admission_epoch,
                                        clear_task,
                                    )
                                    clear_task.add_done_callback(
                                        lambda _task: self.__on_connection_close_done()
                                    )
                            else:
                                logger.trace("RabbitMQ connection closed")
                                forget = True

                # A fresh connection must re-declare the DLX topology, and a fresh run
                # should surface the no-poison-sink warning again.
                self.__dead_letter_ready = False
                self.__poison_drop_warned_queues.clear()
                self.__pending_watermark_warned = False

        finally:
            if forget:
                self.__deferred_guard_forget = None

                if self.__guard_forgotten_epoch != self.__admission_epoch:
                    self.__guard.forget(id(self))
                    self.__guard_forgotten_epoch = self.__admission_epoch

                self.__forget_retired_guards()
            elif (
                cancelled is not None
                and self.__deferred_guard_forget is None
                and self.__guard_forgotten_epoch != self.__admission_epoch
            ):
                pending_task = self.__first_pending_release_task() or clear_task

                if pending_task is not None:
                    self.__deferred_guard_forget = (
                        self.__guard,
                        self.__admission_epoch,
                        pending_task,
                    )

            if cancelled is not None:
                self.__forget_deferred_guard()

        if cancelled is not None:
            raise cancelled

    # ....................... #

    async def __nack_pending_on_close(self) -> None:
        """Best-effort requeue of every pending delivery.

        Failures are logged and swallowed: the broker redelivers unacked
        messages once the connection drops anyway, so a failed requeue only
        delays redelivery — it must not turn ``close()`` into an error path.
        """

        async with self.__pending_lock:
            entries = list(self.__pending.items())

        if not entries:
            return

        if self.__config.redelivery_counting:
            await self.__requeue_counted_on_close(entries)
            return

        results = await asyncio.gather(
            *(message.nack(requeue=True) for _, (_, message) in entries),
            return_exceptions=True,
        )

        disposed: list[tuple[str, AbstractIncomingMessage]] = []

        for (message_id, (_, raw)), result in zip(entries, results, strict=True):
            if isinstance(result, BaseException):
                logger.warning(
                    "RabbitMQ close: failed to nack pending message %s "
                    "(broker redelivers it after the connection drops): %s",
                    message_id,
                    result,
                )
            else:
                disposed.append((message_id, raw))

        await self.__drop_pending_entries(disposed)

    # ....................... #

    async def __requeue_counted_on_close(
        self,
        entries: Sequence[tuple[str, tuple[str, AbstractIncomingMessage]]],
    ) -> None:
        """Counted requeue of pending deliveries at close, grouped per queue.

        Uses the same republish-with-incremented-``x-forze-delivery`` path as
        ``nack(requeue=True)`` so a poison message left pending across a worker
        shutdown keeps advancing its delivery count (otherwise it would stall at
        the broker's ``redelivered``-flag ceiling and never reach parking).
        Best-effort per queue — a failure only delays redelivery.
        """

        by_queue: dict[str, list[tuple[str, AbstractIncomingMessage]]] = {}
        for message_id, (queue, message) in entries:
            by_queue.setdefault(queue, []).append((message_id, message))

        for queue, queue_entries in by_queue.items():
            recorded_ids = {
                id(raw) for _, raw in queue_entries if self.__close_requeued.get(id(raw)) is raw
            }
            recorded_acked = await self.__ack_recorded(queue, queue_entries)
            if recorded_acked:
                await self.__drop_pending_entries(recorded_acked)

            raws = [
                (message_id, raw)
                for message_id, raw in queue_entries
                if id(raw) not in recorded_ids
            ]
            raw_ids = {id(raw): message_id for message_id, raw in raws}
            newly_acked: list[AbstractIncomingMessage] = []

            if raws:
                try:
                    await self.__requeue_counted(
                        queue,
                        [raw for _, raw in raws],
                        on_published=self.__record_close_requeue,
                        on_acked=newly_acked.append,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning(
                        "RabbitMQ close: counted requeue of %d pending message(s) on "
                        "queue %s failed (broker redelivers after the connection "
                        "drops): %s",
                        len(raws),
                        queue,
                        e,
                    )

            if newly_acked:
                await self.__drop_pending_entries([(raw_ids[id(raw)], raw) for raw in newly_acked])

    # ....................... #

    def __require_connection(self) -> AbstractRobustConnection:
        connection = self.__connection

        if connection is None or not self.__is_connection_ready():
            raise exc.internal("RabbitMQ client is not initialized")

        return connection

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        try:
            channel = await self.__require_connection().channel()
            await channel.close()

            return "ok", True
        except Exception as e:
            return str(e), False

    # ....................... #
    # Context helpers

    async def __open_channel(self) -> AbstractChannel:
        channel = await self.__require_connection().channel(
            publisher_confirms=self.__config.publisher_confirms
        )

        if self.__config.prefetch_count > 0:
            await channel.set_qos(prefetch_count=self.__config.prefetch_count)

        return channel

    # ....................... #

    @staticmethod
    async def __close_channel(channel: AbstractChannel) -> None:
        if not channel.is_closed:
            await channel.close()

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

        async with self.__pending_channel_lock:
            if self.__pending_channel is not None and not self.__pending_channel.is_closed:
                return self.__pending_channel, self.__pending_generation

            # Falling through installs a fresh channel — either the first, or a replacement
            # after the previous one closed (a robust-channel reopen following a blip). Any
            # entries still in the pending map were read on the now-defunct channel, so their
            # delivery tags are invalid: a later ack against them raises, and the broker has
            # already requeued them for redelivery on the new channel. Purge the stale tags
            # so post-blip acks don't fail and completed work isn't reprocessed; a genuine
            # first-time open has nothing pending, so the purge is a no-op there.
            # Pending tags with no live channel are stale after a blip or a
            # completed close, so purge them before any read can re-seed them.
            reopening = (
                self.__pending_channel is not None
                or bool(self.__pending)
                or bool(self.__close_requeued)
            )
            channel = await self.__require_connection().channel(publisher_confirms=False)

            if self.__config.prefetch_count > 0:
                await channel.set_qos(prefetch_count=self.__config.prefetch_count)

            # Bump first, then purge, then publish. Bumping under this lock closes the map
            # to the old generation before anything is cleared, so a reader still holding
            # deliveries from the dead channel can no longer re-seed them behind the purge;
            # publishing last keeps the purge from touching a tag read on the replacement.
            if reopening:
                self.__pending_generation += 1
                await self.__purge_pending_on_reopen()

            self.__pending_channel = channel

            return channel, self.__pending_generation

    # ....................... #

    async def __purge_pending_on_reopen(self) -> None:
        """Drop every pending delivery tag after the pending channel is reopened.

        The tags belong to the closed channel and can no longer be acked; the broker
        requeues the underlying messages for redelivery on the fresh channel, where a new
        read re-registers them. Retaining the stale entries would leak the pending map and
        make every subsequent ack against them fail.
        """

        async with self.__pending_lock:
            purged = len(self.__pending)
            self.__pending.clear()
            self.__close_requeued.clear()
            self.__pending_watermark_warned = False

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

        self.__pending[candidate] = (queue, raw)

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

        async with self.__pending_lock:
            if generation != self.__pending_generation:
                return None

            ids = [self.__register_pending_locked(queue, raw) for raw in raws]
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

        async with self.__pending_lock:
            if generation != self.__pending_generation:
                return None

            candidate = self.__register_pending_locked(queue, message)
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

        channel, generation = await self.__require_pending_channel()
        declared = await self.__declare_queue(channel, queue)
        self.__warn_poison_drop_once(queue)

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
        channel, generation = await self.__require_pending_channel()
        declared = await self.__declare_queue(channel, queue)
        self.__warn_poison_drop_once(queue)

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
    ) -> list[tuple[str, AbstractIncomingMessage]]:
        async with self.__pending_lock:
            out: list[tuple[str, AbstractIncomingMessage]] = []

            for message_id in ids:
                entry = self.__pending.get(message_id)

                if entry is None:
                    continue

                pending_queue, message = entry

                if pending_queue != queue:
                    continue

                out.append((message_id, message))

            return out

    # ....................... #

    def __record_close_requeue(self, raw: AbstractIncomingMessage) -> None:
        self.__close_requeued[id(raw)] = raw

    # ....................... #

    async def __ack_recorded(
        self,
        queue: str,
        entries: Sequence[tuple[str, AbstractIncomingMessage]],
    ) -> list[tuple[str, AbstractIncomingMessage]]:
        recorded = [
            (message_id, raw)
            for message_id, raw in entries
            if self.__close_requeued.get(id(raw)) is raw
        ]

        if not recorded:
            return []

        results = await asyncio.gather(
            *(raw.ack() for _, raw in recorded),
            return_exceptions=True,
        )
        acked: list[tuple[str, AbstractIncomingMessage]] = []

        for (message_id, raw), result in zip(recorded, results, strict=True):
            if isinstance(result, BaseException):
                logger.warning(
                    "RabbitMQ: failed to ack recorded message %s on queue %s; "
                    "keeping it pending for retry: %s",
                    message_id,
                    queue,
                    result,
                )
            else:
                acked.append((message_id, raw))

        return acked

    # ....................... #

    async def __drop_pending_entries(
        self,
        entries: Sequence[tuple[str, AbstractIncomingMessage]],
    ) -> None:
        async with self.__pending_lock:
            for message_id, raw in entries:
                entry = self.__pending.get(message_id)

                if entry is not None and entry[1] is raw:
                    del self.__pending[message_id]

                if self.__close_requeued.get(id(raw)) is raw:
                    del self.__close_requeued[id(raw)]

            self.__check_pending_watermark_locked()

    # ....................... #

    @exc_interceptor.coroutine("rabbitmq.ack")  # type: ignore[untyped-decorator]
    async def ack(self, queue: str, ids: Sequence[str]) -> int:
        if not ids:
            return 0

        messages = await self.__pending_by_ids(queue, ids)

        if not messages:
            return 0

        # return_exceptions mirrors the sibling gather sites: one failed ack must not abort
        # the batch and strand the already-acked entries in the pending map. Only the
        # confirmed ones are dropped and counted — a failed ack leaves the delivery
        # genuinely unsettled, so its entry stays for a retry while the channel lives, and
        # the reopen purge clears it if that channel turns out to be dead.
        results = await asyncio.gather(
            *(message.ack() for _, message in messages),
            return_exceptions=True,
        )

        acked_entries: list[tuple[str, AbstractIncomingMessage]] = []

        for (message_id, message), result in zip(messages, results, strict=True):
            if isinstance(result, BaseException):
                logger.warning(
                    "RabbitMQ ack: failed to ack message %s on queue %s; keeping it "
                    "pending for retry (a dead channel is cleared on reopen): %s",
                    message_id,
                    queue,
                    result,
                )
            else:
                acked_entries.append((message_id, message))

        await self.__drop_pending_entries(acked_entries)

        return len(acked_entries)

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

        if not messages:
            return 0

        # ``count=False`` requeues without advancing ``x-forze-delivery``: a plain broker
        # requeue leaves the counter untouched (it stalls at the ``redelivered``-flag ceiling),
        # so a not-the-message's-fault requeue — the runtime draining mid-message — is never
        # driven toward ``max_deliveries`` parking. Only the counted branch bumps the header.
        if requeue and count and self.__config.redelivery_counting:
            # Only the messages whose copy actually reached the broker are requeued. One
            # whose republish failed is still sitting unacked with nothing published, so it
            # is neither counted nor forgotten — keeping it pending is what leaves a retry
            # possible, matching the plain-nack and ack paths.
            recorded_entries = [
                (message_id, message)
                for message_id, message in messages
                if self.__close_requeued.get(id(message)) is message
            ]
            unrecorded_entries = [
                (message_id, message)
                for message_id, message in messages
                if self.__close_requeued.get(id(message)) is not message
            ]
            disposed_entries = await self.__ack_recorded(queue, recorded_entries)

            if unrecorded_entries:
                outcomes = await self.__requeue_counted(
                    queue, [raw for _, raw in unrecorded_entries]
                )
                disposed_entries.extend(
                    (message_id, message)
                    for (message_id, message), republished in zip(
                        unrecorded_entries, outcomes, strict=True
                    )
                    if republished
                )

        else:
            recorded_entries = [
                (message_id, message)
                for message_id, message in messages
                if self.__close_requeued.get(id(message)) is message
            ]
            unrecorded_entries = [
                (message_id, message)
                for message_id, message in messages
                if self.__close_requeued.get(id(message)) is not message
            ]
            disposed_entries = await self.__ack_recorded(queue, recorded_entries)

            if unrecorded_entries:
                # return_exceptions mirrors ack(): one failed nack must not strand the rest in
                # the pending map. Only confirmed dispositions are dropped and counted.
                results = await asyncio.gather(
                    *(message.nack(requeue=requeue) for _, message in unrecorded_entries),
                    return_exceptions=True,
                )

                for (message_id, message), result in zip(unrecorded_entries, results, strict=True):
                    if isinstance(result, BaseException):
                        # Neither counted nor dropped: with requeue=False the caller is parking
                        # poison, and reporting — or forgetting — a park that did not happen
                        # would hide the broker requeuing the still-unacked message. The entry
                        # stays for a retry; the reopen purge clears it if the channel is dead.
                        logger.warning(
                            "RabbitMQ nack: failed to nack message %s on queue %s (requeue=%s); "
                            "keeping it pending for retry: %s",
                            message_id,
                            queue,
                            requeue,
                            result,
                        )

                    else:
                        disposed_entries.append((message_id, message))

        await self.__drop_pending_entries(disposed_entries)

        return len(disposed_entries)

    # ....................... #

    async def __requeue_counted(
        self,
        queue: str,
        raws: Sequence[AbstractIncomingMessage],
        *,
        on_published: Callable[[AbstractIncomingMessage], None] | None = None,
        on_acked: Callable[[AbstractIncomingMessage], None] | None = None,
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

        async with self.channel() as channel:
            await self.__declare_queue(channel, queue)

            # Ack only the originals whose republished copy is on the broker; leave a
            # failed-republish original unacked for broker redelivery (never ack it — that
            # would lose the message). Record each successful publish before the next await
            # (next publish, channel exit, ack) so a cancelled close retry does not
            # republish it.
            for raw in raws:
                try:
                    await channel.default_exchange.publish(
                        self.__with_incremented_delivery(raw, delivery_mode),
                        routing_key=queue,
                    )
                except Exception as e:
                    logger.warning(
                        "RabbitMQ counted requeue: republish failed for message %s on queue %s; "
                        "leaving it unacked for broker redelivery: %s",
                        raw.message_id,
                        queue,
                        e,
                    )
                    outcomes.append(False)
                    continue

                if on_published is not None:
                    on_published(raw)

                republished.append(raw)
                outcomes.append(True)

        # Best-effort acks: a failed ack just redelivers the original (inbox dedup collapses it).
        if republished:
            results = await asyncio.gather(
                *(raw.ack() for raw in republished), return_exceptions=True
            )

            if on_acked is not None:
                for raw, result in zip(republished, results, strict=True):
                    if isinstance(result, BaseException):
                        logger.warning(
                            "RabbitMQ counted requeue: failed to ack original message %s "
                            "on queue %s: %s",
                            raw.message_id,
                            queue,
                            result,
                        )
                    else:
                        on_acked(raw)

        return outcomes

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
