from forze_kafka._compat import require_kafka

require_kafka()

# ....................... #

import asyncio
import ssl
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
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


@attrs.define(slots=True)
class _KafkaShutdown:
    operation: Callable[[], Awaitable[None]]
    description: str
    task: asyncio.Task[bool] | None = None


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
    __retired_guards: list[TransportGuard] = attrs.field(factory=list, init=False)
    __admission_epoch: int = attrs.field(default=0, init=False)
    __guard_forgotten_epoch: int | None = attrs.field(default=None, init=False)
    __deferred_guard_forget: tuple[TransportGuard, TransportGuard, int] | None = attrs.field(
        default=None, init=False
    )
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
            previous_guards = (self.__guard, self.__consumer_guard)
            previous_epoch = self.__admission_epoch
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            policy = guard.policy_for(transport_target)
            context = transport.context(config, policy)
            producer: AIOKafkaProducer | None = None
            admin: AIOKafkaAdminClient | None = None

            try:
                leg = transport.admit(
                    guard,
                    bootstrap_servers,
                    config,
                    target=transport_target,
                    policy=policy,
                    context=context,
                    owner=id(self),
                )
                self.__admission_epoch += 1
                self.__opened = self.__leg = leg
                self.__guard = self.__consumer_guard = guard
                self.__ca_file = guard.policy.ca_file
                opened = True
                self.__bootstrap = bootstrap_servers
                self.__config = config
                self.__ssl_context = context

                producer = AIOKafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    acks=config.acks,
                    enable_idempotence=config.enable_idempotence,
                    compression_type=config.compression_type,
                    linger_ms=config.linger_ms,
                    request_timeout_ms=int(config.request_timeout.total_seconds() * 1000),
                    **self.__security_kwargs(),
                )
                admin = AIOKafkaAdminClient(
                    bootstrap_servers=bootstrap_servers,
                    request_timeout_ms=int(config.request_timeout.total_seconds() * 1000),
                    **self.__security_kwargs(),
                )

                await producer.start()
                await admin.start()

            except BaseException:
                if producer is not None:
                    self.__shutdown_task(
                        producer,
                        producer.stop,
                        "Kafka initialize: producer stop",
                    )

                if admin is not None:
                    self.__shutdown_task(
                        admin,
                        admin.close,
                        "Kafka initialize: admin close",
                    )

                self.__guard, self.__consumer_guard = previous_guards
                self.__admission_epoch = previous_epoch

                if guard is previous_guards[0]:
                    self.__deferred_guard_forget = (
                        guard,
                        previous_guards[1],
                        previous_epoch,
                    )
                    self.__forget_deferred_guard()
                else:
                    self.__retire_guards((guard,), previous_guards[0])

                raise

            # Publish both only once both started — the ready lambda then flips.
            self.__producer = producer
            self.__admin = admin
            self.__retire_guards(previous_guards, guard)

            logger.trace("Kafka client started")

        await self.__lifecycle.initialize(
            setup,
            ready=lambda: self.__producer is not None,
        )

        # Opened by an earlier call: a guard this one brings judges the open leg too.
        if not opened and transport_guard is not None and self.__opened is not None:
            # A probe under this guard trusts its policy's CA file, not the one the open client's
            # context was built with, so it measures that client only where the two agree.
            anchored = transport_guard.policy.ca_file == self.__ca_file
            leg = attrs.evolve(
                self.__opened,
                target=transport_target,
                accepts_context=self.__opened.accepts_context and anchored,
            )
            previous = self.__guard
            self.__leg = leg
            self.__consumer_guard = transport_guard

            with previous.changing(transport_guard):
                transport_guard.check(leg)

                if transport_guard is not previous:
                    previous.forget(id(self))

                transport_guard.admit(leg, owner=id(self), context=self.__ssl_context)
                self.__admission_epoch += 1
            self.__guard = transport_guard

    # ....................... #

    def __admit_consumer(self) -> None:
        """Judge the client's leg before a consumer connects on it, as its producer's was.

        Where the opened leg no longer passes under the latest guard for key exchange, try every
        configured bootstrap server in the order listed under that guard.
        """

        if self.__leg is None:
            return

        guard = self.__consumer_guard

        try:
            guard.admit(self.__leg, owner=id(self), context=self.__ssl_context)
            self.__admission_epoch += 1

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
            owner=id(self),
            anchored=anchored,
            skip={(self.__leg.host or "", self.__leg.port)},
        )
        self.__admission_epoch += 1

    # ....................... #

    async def close(self) -> None:
        await self.__lifecycle.close(self.__teardown)

    # ....................... #

    def __ensure_shutdown_task(
        self,
        key: int,
        record: _KafkaShutdown,
    ) -> asyncio.Task[bool]:
        task = record.task

        if task is not None and not task.done():
            return task

        async def run() -> bool:
            try:
                await record.operation()
            except asyncio.CancelledError:
                logger.warning("%s was interrupted", record.description)
                return False
            except BaseException:  # pragma: no cover - close must never raise
                logger.warning("%s failed", record.description, exc_info=True)
                return False

            # Only a confirmed release leaves the record; a failed or cancelled one stays
            # for the next close to retry with a fresh task.
            self.__shutdowns.pop(key, None)

            return True

        task = asyncio.create_task(run())
        record.task = task
        task.add_done_callback(lambda _task: self.__on_shutdown_done())

        return task

    # ....................... #

    def __shutdown_task(
        self,
        resource: object,
        operation: Callable[[], Awaitable[None]],
        description: str,
    ) -> asyncio.Task[bool]:
        key = id(resource)
        record = self.__shutdowns.get(key)

        if record is None:
            record = _KafkaShutdown(operation=operation, description=description)
            self.__shutdowns[key] = record

        return self.__ensure_shutdown_task(key, record)

    # ....................... #

    def __retire_guards(
        self,
        guards: Sequence[TransportGuard],
        current: TransportGuard,
    ) -> None:
        for guard in guards:
            if (
                guard is current
                or guard.evidence is current.evidence
                or any(guard is retired for retired in self.__retired_guards)
            ):
                continue

            self.__retired_guards.append(guard)

        self.__forget_retired_guards()

    # ....................... #

    def __forget_retired_guards(self) -> None:
        if self.__shutdowns:
            return

        active_evidence = {
            id(guard.evidence)
            for guard in (self.__guard, self.__consumer_guard)
            if getattr(guard, "evidence", None) is not None
        }
        retired = self.__retired_guards
        self.__retired_guards = []
        for guard in retired:
            evidence = getattr(guard, "evidence", None)

            if evidence is not None and id(evidence) in active_evidence:
                continue

            guard.forget(id(self))

    # ....................... #

    def __forget_deferred_guard(self) -> None:
        deferred = self.__deferred_guard_forget

        if deferred is None or self.__shutdowns:
            return

        if self.__producer is not None or self.__admin is not None or self.__consumers:
            return

        self.__deferred_guard_forget = None
        guard, consumer_guard, epoch = deferred

        if epoch != self.__admission_epoch:
            return

        guard.forget(id(self))

        if consumer_guard is not guard:
            consumer_guard.forget(id(self))

        self.__guard_forgotten_epoch = epoch
        self.__forget_retired_guards()

    # ....................... #

    def __on_shutdown_done(self) -> None:
        self.__forget_deferred_guard()
        self.__forget_retired_guards()

    # ....................... #

    async def __drain_shutdowns(self, skip: set[int]) -> bool:
        """Wait for retained shutdowns whose owning-map entry is already gone.

        Returns whether every retained shutdown released its resource. A shutdown that
        failed this teardown is left for the next close instead of retried in a loop; one
        retained by an earlier close is retried here with a fresh task.
        """

        failed = set(skip)

        while True:
            pending = [
                (key, record) for key, record in self.__shutdowns.items() if key not in failed
            ]

            if not pending:
                return not self.__shutdowns

            for key, record in pending:
                task = self.__ensure_shutdown_task(key, record)
                released = await asyncio.shield(task)

                if not released:
                    failed.add(key)

    # ....................... #

    async def __teardown(self) -> None:
        cancelled: asyncio.CancelledError | None = None
        forget = True
        failed: set[int] = set()
        try:
            try:
                async with self.__consumer_lock:
                    consumers = list(self.__consumers.items())
            except asyncio.CancelledError as error:
                forget = False
                cancelled = error
                raise

            for key, consumer in consumers:
                try:
                    async with self.__consumer_lock:
                        if self.__consumers.get(key) is consumer:
                            del self.__consumers[key]
                except asyncio.CancelledError as error:
                    forget = False
                    cancelled = error
                    raise

                task = self.__shutdown_task(
                    consumer,
                    consumer.stop,
                    "Kafka close: consumer stop",
                )
                try:
                    released = await asyncio.shield(task)
                except asyncio.CancelledError as error:
                    forget = False
                    cancelled = error
                    raise

                if not released:
                    forget = False
                    failed.add(id(consumer))

            if self.__producer is not None:
                producer = self.__producer
                self.__producer = None
                task = self.__shutdown_task(
                    producer,
                    producer.stop,
                    "Kafka close: producer stop",
                )
                try:
                    released = await asyncio.shield(task)
                except asyncio.CancelledError as error:
                    cancelled = error
                else:
                    if not released:
                        forget = False
                        failed.add(id(producer))

            if self.__admin is not None:
                admin = self.__admin
                self.__admin = None
                task = self.__shutdown_task(
                    admin,
                    admin.close,
                    "Kafka close: admin close",
                )
                try:
                    released = await asyncio.shield(task)
                except asyncio.CancelledError as error:
                    cancelled = cancelled or error
                else:
                    if not released:
                        forget = False
                        failed.add(id(admin))

            if cancelled is None:
                try:
                    drained = await self.__drain_shutdowns(failed)
                except asyncio.CancelledError as error:
                    cancelled = error
                else:
                    if not drained:
                        forget = False

        finally:
            if forget and cancelled is None:
                self.__deferred_guard_forget = None

                if self.__guard_forgotten_epoch != self.__admission_epoch:
                    self.__guard.forget(id(self))

                    if self.__consumer_guard is not self.__guard:
                        self.__consumer_guard.forget(id(self))

                    self.__guard_forgotten_epoch = self.__admission_epoch

                self.__forget_retired_guards()
            elif cancelled is not None and self.__guard_forgotten_epoch != self.__admission_epoch:
                self.__deferred_guard_forget = (
                    self.__guard,
                    self.__consumer_guard,
                    self.__admission_epoch,
                )
                self.__forget_deferred_guard()

        if cancelled is not None:
            raise cancelled

        logger.trace("Kafka client closed")

    # ....................... #

    def __security_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"security_protocol": self.__config.security_protocol}

        if self.__ssl_context is not None:
            kwargs["ssl_context"] = self.__ssl_context

        if self.__config.sasl_mechanism is not None:  # pragma: no cover - needs a SASL broker
            kwargs["sasl_mechanism"] = self.__config.sasl_mechanism
            kwargs["sasl_plain_username"] = self.__config.sasl_plain_username
            kwargs["sasl_plain_password"] = (
                self.__config.sasl_plain_password.get_secret_value()
                if self.__config.sasl_plain_password is not None
                else None
            )

        return kwargs

    # ....................... #

    def __require_producer(self) -> AIOKafkaProducer:
        if self.__producer is None:
            raise exc.configuration("Kafka client is not initialized")

        return self.__producer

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

        async with self.__consumer_lock:
            cached = self.__consumers.get(key)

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
                max_poll_records if max_poll_records is not None else self.__config.max_poll_records
            ),
            request_timeout_ms=int(self.__config.request_timeout.total_seconds() * 1000),
            **self.__security_kwargs(),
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

        async with self.__consumer_lock:
            winner = self.__consumers.setdefault(key, consumer)

        if winner is not consumer:  # pragma: no cover - concurrent same-key race
            with suppress(Exception):
                await consumer.stop()

        return winner

    # ....................... #

    async def discard_consumer(self, consumer: AIOKafkaConsumer) -> None:
        """Evict a pooled consumer whose in-memory fetch position can no longer be trusted.

        The next :meth:`get_consumer` for its key builds a fresh one, and a fresh consumer starts
        where the group committed — which is what makes eviction the fail-closed answer to a
        rewind that did not happen. Idempotent, and it must never raise: the consumer is being
        thrown away precisely because it is already suspect, and the caller is on a path where a
        second failure would take the original one down with it.
        """

        async with self.__consumer_lock:
            for key in [k for k, pooled in self.__consumers.items() if pooled is consumer]:
                del self.__consumers[key]

        task = self.__shutdown_task(
            consumer,
            consumer.stop,
            "Kafka discard_consumer: consumer stop",
        )

        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            raise

    # ....................... #

    @exc_interceptor.coroutine("kafka.new_transient_consumer")
    async def new_transient_consumer(
        self,
        *,
        group: str | None = None,
    ) -> AIOKafkaConsumer:
        self.__admit_consumer()
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.__bootstrap,
            group_id=group,
            enable_auto_commit=False,
            request_timeout_ms=int(self.__config.request_timeout.total_seconds() * 1000),
            **self.__security_kwargs(),
        )
        await consumer.start()

        return consumer

    # ....................... #

    async def admin(self) -> AIOKafkaAdminClient:
        if self.__admin is None:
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
        return ("Kafka", self.__producer is not None)
