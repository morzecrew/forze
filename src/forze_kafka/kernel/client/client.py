from forze_kafka._compat import require_kafka

require_kafka()

# ....................... #

import asyncio
import ssl
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, final

import attrs
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.structs import RecordMetadata

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    KEX_UNMET,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportLeg,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import GuardedLifecycle

from .. import transport
from .._logger import logger
from ..rebalance import KafkaCommitRebalanceListener
from .errors import exc_interceptor
from .port import KafkaClientPort
from .value_objects import KafkaConfig

# ----------------------- #

_ConsumerKey = tuple[str, str, tuple[str, ...]]
"""Pool key for a data-plane consumer: ``(group, member, sorted topics)``."""

_STARTING = "starting"
_READY = "ready"
_CLOSING = "closing"
_FAILED = "failed"
_CLOSED = "closed"


@attrs.define(slots=True, eq=False)
class _KafkaGeneration:
    """One set of resources started under one evidence token."""

    guard: TransportGuard
    state: str = _STARTING
    bindings: list[TransportGuard] = attrs.field(factory=list)
    producer: Any = None
    admin: Any = None
    consumers: dict[_ConsumerKey, Any] = attrs.field(factory=dict)
    leases: int = 0
    leases_idle: asyncio.Event = attrs.field(factory=asyncio.Event)
    seeded: bool = False

    def __attrs_post_init__(self) -> None:
        self.leases_idle.set()

    def bind(self, guard: TransportGuard) -> None:
        if not any(existing is guard for existing in self.bindings):
            self.bindings.append(guard)


@attrs.define(slots=True)
class _KafkaShutdown:
    resource: object
    token: _KafkaGeneration
    operation: Callable[[], Awaitable[None]]
    description: str
    task: asyncio.Task[bool] | None = None
    attempted: bool = False
    confirmed: bool = False


# ....................... #


# ....................... #


@final
@attrs.define(slots=True)
class KafkaClient(KafkaClientPort):
    """Owns a shared producer + admin client and a pool of consumers.

    The producer and admin client are started once in :meth:`initialize` and
    stopped in :meth:`close`. Data-plane consumers are created lazily per
    ``(group, member, topics)`` and pooled so the same instance serves a read
    and its follow-up commit; :meth:`close` stops every pooled consumer. Replay
    / lag inspection uses short-lived :meth:`new_transient_consumer` handles the
    caller stops itself.
    """

    __bootstrap: str = attrs.field(default="", init=False)
    __config: KafkaConfig = attrs.field(factory=KafkaConfig, init=False)
    __ssl_context: ssl.SSLContext | None = attrs.field(default=None, init=False)
    __producer: AIOKafkaProducer | None = attrs.field(default=None, init=False)
    __admin: AIOKafkaAdminClient | None = attrs.field(default=None, init=False)
    __consumers: dict[_ConsumerKey, AIOKafkaConsumer] = attrs.field(factory=dict, init=False)
    __consumer_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False)
    __shutdowns: dict[int, _KafkaShutdown] = attrs.field(factory=dict, init=False)
    __generations: list[_KafkaGeneration] = attrs.field(factory=list, init=False)
    __active: _KafkaGeneration | None = attrs.field(default=None, init=False)
    __lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    __opened: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; each later guard's leg derives from it."""
    __ca_file: str | None = attrs.field(default=None, init=False)
    """The CA file of the policy the open client's context was built with."""
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg judged again, under the latest guard, before each consumer connects."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""
    __consumer_guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The latest guard brought, which judges each consumer's leg even when it refused the
    open leg."""

    # ....................... #

    @property
    def transport_leg(self) -> TransportLeg | None:
        """The leg the open client was admitted on, by the bootstrap server that passed; ``None``
        until it opens."""

        return self.__opened

    # ....................... #
    # Lifecycle

    async def initialize(
        self,
        bootstrap_servers: str,
        *,
        config: KafkaConfig = KafkaConfig(),
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_kafka:KafkaClient",
    ) -> None:
        """Start the producer and the admin client, once; later calls start nothing.

        The leg is admitted before anything connects, on the first bootstrap server the guard
        admits in the order listed, and again on that server, with the latest guard, before each
        consumer this client creates connects. Where the policy asks for a CA file or a TLS 1.3
        floor, ``SSL`` and ``SASL_SSL`` run on the policy's context.

        :param bootstrap_servers: Comma-separated ``host:port`` bootstrap servers.
        :param config: Client configuration.
        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the leg the client opened, and the call raises
            where it refuses that leg; either way it judges the client's consumers from then on.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg; or when the CA file cannot be loaded.
        """

        opened = False

        async def setup() -> None:
            nonlocal opened
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            policy = guard.policy_for(transport_target)
            context = transport.context(config, policy)
            generation = _KafkaGeneration(
                guard=guard,
                bindings=[],
            )
            generation.bind(guard)
            self.__generations.append(generation)

            try:
                leg = transport.admit(
                    guard,
                    bootstrap_servers,
                    config,
                    target=transport_target,
                    policy=policy,
                    context=context,
                    owner=generation,
                )
                producer = AIOKafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    acks=config.acks,
                    enable_idempotence=config.enable_idempotence,
                    compression_type=config.compression_type,
                    linger_ms=config.linger_ms,
                    request_timeout_ms=int(config.request_timeout.total_seconds() * 1000),
                    **self.__security_kwargs(config, context),
                )
                generation.producer = producer
                self.__register_shutdown(
                    generation,
                    producer,
                    producer.stop,
                    "Kafka initialize: producer stop",
                )
                admin = AIOKafkaAdminClient(
                    bootstrap_servers=bootstrap_servers,
                    request_timeout_ms=int(config.request_timeout.total_seconds() * 1000),
                    **self.__security_kwargs(config, context),
                )
                generation.admin = admin
                self.__register_shutdown(
                    generation,
                    admin,
                    admin.close,
                    "Kafka initialize: admin close",
                )

                await producer.start()
                await admin.start()

            except BaseException:
                generation.state = _FAILED
                generation.producer = None
                generation.admin = None
                self.__start_generation_releases(generation)
                raise

            generation.state = _READY
            self.__active = generation
            self.__producer = producer
            self.__admin = admin
            self.__consumers = generation.consumers
            self.__opened = self.__leg = leg
            self.__guard = self.__consumer_guard = guard
            self.__ca_file = guard.policy.ca_file
            self.__bootstrap = bootstrap_servers
            self.__config = config
            self.__ssl_context = context
            opened = True

            logger.trace("Kafka client started")

        await self.__lifecycle.initialize(
            setup,
            ready=self.__is_ready,
        )

        # Opened by an earlier call: a guard this one brings judges the open leg too.
        if (
            not opened
            and transport_guard is not None
            and self.__opened is not None
            and self.__active is not None
        ):
            # A probe under this guard trusts its policy's CA file, not the one the open client's
            # context was built with, so it measures that client only where the two agree.
            anchored = transport_guard.policy.ca_file == self.__ca_file
            leg = attrs.evolve(
                self.__opened,
                target=transport_target,
                accepts_context=self.__opened.accepts_context and anchored,
            )
            previous = self.__guard
            generation = self.__active
            self.__leg = leg
            self.__consumer_guard = transport_guard

            with previous.changing(transport_guard):
                transport_guard.check(leg)
                generation.bind(transport_guard)
                transport_guard.admit(leg, owner=generation, context=self.__ssl_context)

            self.__guard = transport_guard
            generation.guard = transport_guard

    # ....................... #

    def __is_ready(self) -> bool:
        active = self.__active
        return (
            active is not None
            and active.state == _READY
            and self.__producer is not None
            and self.__admin is not None
        )

    # ....................... #

    def __require_active_generation(self) -> _KafkaGeneration:
        if not self.__is_ready() or self.__active is None:
            raise exc.configuration("Kafka client is not initialized")

        return self.__active

    # ....................... #

    def __acquire_lease(self, generation: _KafkaGeneration) -> None:
        generation.leases += 1
        generation.leases_idle.clear()

    # ....................... #

    def __release_lease(self, generation: _KafkaGeneration) -> None:
        generation.leases = max(0, generation.leases - 1)

        if generation.leases == 0:
            generation.leases_idle.set()
            self.__finalize_closed_generations()

    # ....................... #

    def __admit_consumer(self) -> None:
        """Judge the client's leg before a consumer connects on it, as its producer's was.

        Where the opened leg no longer passes under the latest guard for key exchange, try every
        configured bootstrap server in the order listed under that guard.
        """

        if self.__leg is None:
            return

        generation = self.__require_active_generation()
        guard = self.__consumer_guard
        generation.bind(guard)

        try:
            guard.admit(self.__leg, owner=generation, context=self.__ssl_context)
            return

        except CoreException as error:
            if error.code != TRANSPORT_REFUSED or (error.details or {}).get("rules") != [KEX_UNMET]:
                raise

        # A probe under this guard trusts its policy's CA file, not the one the open client's
        # context was built with, so it measures that client only where the two agree.
        anchored = guard.policy.ca_file == self.__ca_file
        transport.admit(
            guard,
            self.__bootstrap,
            self.__config,
            target=self.__leg.target,
            policy=guard.policy_for(self.__leg.target),
            context=self.__ssl_context,
            owner=generation,
            anchored=anchored,
            skip={(self.__leg.host or "", self.__leg.port)},
        )

    # ....................... #

    async def close(self) -> None:
        await self.__lifecycle.close(self.__teardown)

    # ....................... #

    def __ensure_seeded_generation(self) -> None:
        """Create the generation backing a client populated directly in a test."""

        if self.__active is not None and not self.__active.seeded:
            return

        if self.__active is not None and self.__active.seeded:
            active = self.__active
            active.guard = self.__guard
            active.bind(self.__guard)
            active.bind(self.__consumer_guard)

            if self.__producer is not None and active.producer is None:
                active.producer = self.__producer
            if self.__admin is not None and active.admin is None:
                active.admin = self.__admin
            if self.__consumers and active.consumers is not self.__consumers:
                active.consumers = self.__consumers
            return

        if (
            self.__producer is None
            and self.__admin is None
            and not self.__consumers
            and self.__guard is DEFAULT_TRANSPORT_GUARD
            and self.__consumer_guard is DEFAULT_TRANSPORT_GUARD
        ):
            return

        generation = _KafkaGeneration(
            guard=self.__guard,
            state=_READY,
            producer=self.__producer,
            admin=self.__admin,
            consumers=self.__consumers,
            seeded=True,
        )
        generation.bind(self.__guard)
        generation.bind(self.__consumer_guard)
        self.__generations.append(generation)
        self.__active = generation

    # ....................... #

    def __register_shutdown(
        self,
        generation: _KafkaGeneration,
        resource: object,
        operation: Callable[[], Awaitable[None]],
        description: str,
    ) -> _KafkaShutdown:
        key = id(resource)
        record = self.__shutdowns.get(key)

        if record is not None:
            return record

        record = _KafkaShutdown(
            resource=resource,
            token=generation,
            operation=operation,
            description=description,
        )
        self.__shutdowns[key] = record
        return record

    # ....................... #

    async def __continue_release(self, resource: object) -> bool | None:
        """Continue a latched aiokafka close, or ``None`` when there is no safe continuation."""

        if not getattr(resource, "_closed", False):
            return None

        if hasattr(resource, "_sender"):
            sender = getattr(resource, "_sender", None)
            accumulator = getattr(resource, "_message_accumulator", None)

            if sender is not None:
                tasks: list[asyncio.Task[Any]] = []
                sender_task = getattr(sender, "sender_task", None)

                if accumulator is not None:
                    tasks.append(asyncio.create_task(accumulator.close()))

                if sender_task is not None:
                    tasks.append(sender_task)

                if tasks:
                    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

                await sender.close()

            client = getattr(resource, "client", None) or getattr(resource, "_client", None)
            if client is None:
                return False
            await client.close()
            return True

        if hasattr(resource, "_coordinator") or hasattr(resource, "_fetcher"):
            closed_any = False

            for name in ("_coordinator", "_fetcher", "_client"):
                component = getattr(resource, name, None)
                if component is None:
                    continue
                closed_any = True
                await component.close()

            return closed_any

        if hasattr(resource, "_client"):
            client = getattr(resource, "_client", None)
            if client is None:
                return False
            await client.close()
            return True

        return False

    # ....................... #

    def __ensure_shutdown_task(self, record: _KafkaShutdown) -> asyncio.Task[bool]:
        task = record.task

        if task is not None and not task.done():
            return task

        async def run() -> bool:
            try:
                continuation = await self.__continue_release(record.resource)

                if continuation is None:
                    record.attempted = True
                    await record.operation()
                elif not continuation:
                    raise RuntimeError("no safe continuation for latched resource")

            except asyncio.CancelledError:
                logger.warning("%s was interrupted", record.description)
                return False
            except BaseException:  # pragma: no cover - close must never raise
                logger.warning("%s failed", record.description, exc_info=True)
                return False

            record.confirmed = True
            key = id(record.resource)

            if self.__shutdowns.get(key) is record:
                del self.__shutdowns[key]

            return True

        task = asyncio.create_task(run())
        record.task = task
        task.add_done_callback(lambda _task: self.__on_shutdown_done())

        return task

    # ....................... #

    def __start_generation_releases(self, generation: _KafkaGeneration) -> None:
        records = [
            record for record in list(self.__shutdowns.values()) if record.token is generation
        ]

        for record in records:
            self.__ensure_shutdown_task(record)

        if not records:
            self.__finalize_closed_generations()

    # ....................... #

    def __generation_has_handles(self, generation: _KafkaGeneration) -> bool:
        if (
            generation.leases > 0
            or generation.consumers
            or generation.producer is not None
            or generation.admin is not None
        ):
            return True

        return any(record.token is generation for record in self.__shutdowns.values())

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

    def __on_shutdown_done(self) -> None:
        self.__finalize_closed_generations()

    # ....................... #

    async def __drain_shutdowns(self, failed: set[int]) -> bool:
        while True:
            pending = [
                (key, record) for key, record in list(self.__shutdowns.items()) if key not in failed
            ]

            if not pending:
                return not self.__shutdowns

            for key, record in pending:
                task = self.__ensure_shutdown_task(record)
                released = await asyncio.shield(task)

                if not released:
                    failed.add(key)

    # ....................... #

    async def __teardown(self) -> None:
        self.__ensure_seeded_generation()
        generations = list(self.__generations)
        cancelled: asyncio.CancelledError | None = None
        failed: set[int] = set()

        for generation in generations:
            if generation.producer is not None:
                self.__register_shutdown(
                    generation,
                    generation.producer,
                    generation.producer.stop,
                    "Kafka close: producer stop",
                )
            if generation.admin is not None:
                self.__register_shutdown(
                    generation,
                    generation.admin,
                    generation.admin.close,
                    "Kafka close: admin close",
                )
            for consumer in generation.consumers.values():
                self.__register_shutdown(
                    generation,
                    consumer,
                    consumer.stop,
                    "Kafka close: consumer stop",
                )

        for generation in generations:
            generation.state = _CLOSING

        # Close waits only for resource-creating/admitting leases; pure I/O abandons.
        for generation in generations:
            try:
                await generation.leases_idle.wait()
            except asyncio.CancelledError as error:
                cancelled = error
                break

        if cancelled is not None:
            self.__resolve_generation_states(generations, failed)
            raise cancelled

        try:
            try:
                async with self.__consumer_lock:
                    consumers = [
                        (generation, key, consumer)
                        for generation in generations
                        for key, consumer in list(generation.consumers.items())
                    ]
            except asyncio.CancelledError as error:
                cancelled = error
                raise

            for generation, key, consumer in consumers:
                try:
                    async with self.__consumer_lock:
                        if generation.consumers.get(key) is consumer:
                            del generation.consumers[key]

                    if generation is self.__active:
                        self.__consumers = generation.consumers
                except asyncio.CancelledError as error:
                    cancelled = error
                    raise

                record = self.__register_shutdown(
                    generation,
                    consumer,
                    consumer.stop,
                    "Kafka close: consumer stop",
                )
                task = self.__ensure_shutdown_task(record)
                try:
                    released = await asyncio.shield(task)
                except asyncio.CancelledError as error:
                    cancelled = error
                    raise

                if not released:
                    failed.add(id(consumer))

            for generation in generations:
                if generation.producer is not None:
                    producer = generation.producer
                    generation.producer = None

                    if self.__active is generation and self.__producer is producer:
                        self.__producer = None

                    record = self.__register_shutdown(
                        generation,
                        producer,
                        producer.stop,
                        "Kafka close: producer stop",
                    )
                    task = self.__ensure_shutdown_task(record)
                    try:
                        released = await asyncio.shield(task)
                    except asyncio.CancelledError as error:
                        cancelled = cancelled or error
                    else:
                        if not released:
                            failed.add(id(producer))

                if generation.admin is not None:
                    admin = generation.admin
                    generation.admin = None

                    if self.__active is generation and self.__admin is admin:
                        self.__admin = None

                    record = self.__register_shutdown(
                        generation,
                        admin,
                        admin.close,
                        "Kafka close: admin close",
                    )
                    task = self.__ensure_shutdown_task(record)
                    try:
                        released = await asyncio.shield(task)
                    except asyncio.CancelledError as error:
                        cancelled = cancelled or error
                    else:
                        if not released:
                            failed.add(id(admin))

            if cancelled is None:
                try:
                    await self.__drain_shutdowns(failed)
                except asyncio.CancelledError as error:
                    cancelled = error

        finally:
            self.__resolve_generation_states(generations, failed)

        if cancelled is not None:
            raise cancelled

        logger.trace("Kafka client closed")

    # ....................... #

    def __resolve_generation_states(
        self,
        generations: Sequence[_KafkaGeneration],
        failed: set[int],
    ) -> None:
        for generation in generations:
            failed_for_generation = any(
                key in failed and record.token is generation
                for key, record in self.__shutdowns.items()
            )
            if failed_for_generation:
                generation.state = _FAILED

        self.__finalize_closed_generations()

    # ....................... #

    @staticmethod
    def __security_kwargs(
        config: KafkaConfig,
        ssl_context: ssl.SSLContext | None = None,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"security_protocol": config.security_protocol}

        if ssl_context is not None:
            kwargs["ssl_context"] = ssl_context

        if config.sasl_mechanism is not None:  # pragma: no cover - needs a SASL broker
            kwargs["sasl_mechanism"] = config.sasl_mechanism
            kwargs["sasl_plain_username"] = config.sasl_plain_username
            kwargs["sasl_plain_password"] = (
                config.sasl_plain_password.get_secret_value()
                if config.sasl_plain_password is not None
                else None
            )

        return kwargs

    # ....................... #

    def __require_producer(self) -> AIOKafkaProducer:
        if not self.__is_ready():
            raise exc.configuration("Kafka client is not initialized")

        return self.__producer  # type: ignore[return-value]

    # ....................... #
    # Data plane

    @exc_interceptor.coroutine("kafka.send")
    async def send(
        self,
        topic: str,
        value: bytes,
        *,
        key: bytes | None = None,
        headers: Sequence[tuple[str, bytes]] | None = None,
        timestamp_ms: int | None = None,
    ) -> RecordMetadata:
        return await self.__require_producer().send_and_wait(
            topic,
            value,
            key=key,
            headers=list(headers) if headers else None,
            timestamp_ms=timestamp_ms,
        )

    # ....................... #

    @exc_interceptor.coroutine("kafka.get_consumer")
    async def get_consumer(
        self,
        *,
        group: str,
        member: str,
        topics: Sequence[str],
        auto_offset_reset: str | None = None,
        max_poll_records: int | None = None,
        listener: ConsumerRebalanceListener | None = None,
    ) -> AIOKafkaConsumer:
        key: _ConsumerKey = (group, member, tuple(sorted(topics)))
        generation = self.__require_active_generation()
        self.__acquire_lease(generation)

        try:
            async with self.__consumer_lock:
                cached = generation.consumers.get(key)

            if cached is not None:
                return cached

            self.__admit_consumer()
            consumer = AIOKafkaConsumer(
                bootstrap_servers=self.__bootstrap,
                group_id=group,
                client_id=member,
                enable_auto_commit=False,
                auto_offset_reset=auto_offset_reset or self.__config.auto_offset_reset,
                max_poll_records=(
                    max_poll_records
                    if max_poll_records is not None
                    else self.__config.max_poll_records
                ),
                request_timeout_ms=int(self.__config.request_timeout.total_seconds() * 1000),
                **self.__security_kwargs(self.__config, self.__ssl_context),
            )
            # Subscribe explicitly (not via the constructor's ``*topics``) so a
            # rebalance *listener* rides the subscription: on assign the offset-log
            # consumer rewinds to committed, on revoke it drops stale routing — a
            # routine rebalance then never crashes the commit or skips records.
            consumer.subscribe(topics=list(topics), listener=listener)

            # Bind the live consumer so the listener's assignment seek can act on it;
            # done before start so the first group join already sees it.
            if isinstance(listener, KafkaCommitRebalanceListener):
                listener.consumer = consumer

            # Start outside the lock so an unrelated consumer's slow start does not
            # serialize others; a concurrent racer for the same key is de-duplicated.
            await consumer.start()

            if generation.state != _READY or self.__active is not generation:
                await self.__stop_nonready_consumer(generation, consumer)
                raise exc.configuration("Kafka client is not initialized")

            async with self.__consumer_lock:
                winner = generation.consumers.setdefault(key, consumer)

            if winner is not consumer:  # pragma: no cover - concurrent same-key race
                await self.__stop_nonready_consumer(generation, consumer)

            return winner

        finally:
            self.__release_lease(generation)

    # ....................... #

    async def __stop_nonready_consumer(
        self,
        generation: _KafkaGeneration,
        consumer: AIOKafkaConsumer,
    ) -> None:
        record = self.__register_shutdown(
            generation,
            consumer,
            consumer.stop,
            "Kafka discard_consumer: consumer stop",
        )
        task = self.__ensure_shutdown_task(record)
        await asyncio.shield(task)

    # ....................... #

    async def discard_consumer(self, consumer: AIOKafkaConsumer) -> None:
        """Evict a pooled consumer whose in-memory fetch position can no longer be trusted.

        The next :meth:`get_consumer` for its key builds a fresh one, and a fresh consumer starts
        where the group committed — which is what makes eviction the fail-closed answer to a
        rewind that did not happen. Idempotent, and it must never raise: the consumer is being
        thrown away precisely because it is already suspect, and the caller is on a path where a
        second failure would take the original one down with it.
        """

        generation = self.__active

        if generation is None:
            self.__ensure_seeded_generation()
            generation = self.__active

        if generation is None:
            return

        async with self.__consumer_lock:
            for key in [k for k, pooled in generation.consumers.items() if pooled is consumer]:
                del generation.consumers[key]

            if generation.consumers is not self.__consumers:
                for key in [k for k, pooled in self.__consumers.items() if pooled is consumer]:
                    del self.__consumers[key]

        record = self.__register_shutdown(
            generation,
            consumer,
            consumer.stop,
            "Kafka discard_consumer: consumer stop",
        )
        task = self.__ensure_shutdown_task(record)

        await asyncio.shield(task)

    # ....................... #

    @exc_interceptor.coroutine("kafka.new_transient_consumer")
    async def new_transient_consumer(
        self,
        *,
        group: str | None = None,
    ) -> AIOKafkaConsumer:
        generation = self.__require_active_generation()
        self.__acquire_lease(generation)

        try:
            self.__admit_consumer()
            consumer = AIOKafkaConsumer(
                bootstrap_servers=self.__bootstrap,
                group_id=group,
                enable_auto_commit=False,
                request_timeout_ms=int(self.__config.request_timeout.total_seconds() * 1000),
                **self.__security_kwargs(self.__config, self.__ssl_context),
            )
            await consumer.start()

            if generation.state != _READY or self.__active is not generation:
                await self.__stop_nonready_consumer(generation, consumer)
                raise exc.configuration("Kafka client is not initialized")

            return consumer

        finally:
            self.__release_lease(generation)

    # ....................... #

    async def admin(self) -> AIOKafkaAdminClient:
        if not self.__is_ready() or self.__admin is None:
            raise exc.configuration("Kafka client is not initialized")

        return self.__admin

    # ....................... #

    def group_config(self) -> Mapping[str, object]:
        return {
            "auto_offset_reset": self.__config.auto_offset_reset,
            "max_poll_records": self.__config.max_poll_records,
        }

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        return ("Kafka", self.__is_ready())
