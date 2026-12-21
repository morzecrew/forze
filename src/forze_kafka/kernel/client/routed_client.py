"""Kafka client that resolves bootstrap servers per tenant via :class:`~forze.application.contracts.secrets.SecretsPort`."""

from collections.abc import Callable, Mapping, Sequence
from typing import final
from uuid import UUID

import attrs
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.structs import RecordMetadata

from forze.application.contracts.secrets import SecretRef, SecretsPort
from forze.application.contracts.tenancy.routed_client_base import (
    DsnRoutedTenantClientBase,
)
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)

from .. import transport
from .client import KafkaClient
from .port import KafkaClientPort
from .value_objects import KafkaConfig

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class RoutedKafkaClient(DsnRoutedTenantClientBase[KafkaClient], KafkaClientPort):
    """Routes each call to a lazily created :class:`KafkaClient` for the current tenant.

    Bootstrap-server strings are resolved via :meth:`SecretsPort.resolve_str` and
    ``secret_ref_for_tenant`` — the ``dedicated`` tenancy tier for offset-log
    streams. Use
    :func:`~forze.application.execution.lifecycle.builtin.routed_client_lifecycle_step` after
    registering the same instance under :data:`KafkaClientDepKey`.

    Every operation runs inside a pool scope (``client_scope``), so ``guarded=True`` is
    fully supported: a rotation eviction drains a client only after in-flight operations
    finish. The consume side needs nothing further — the commit-stream adapter calls
    :meth:`get_consumer` on every ``read``, so an eviction already takes effect at the
    next read; what the lease adds is that the old client is not disposed underneath an
    in-flight poll.
    """

    secrets: SecretsPort
    secret_ref_for_tenant: Callable[[UUID], SecretRef] | Mapping[UUID, SecretRef]
    tenant_provider: Callable[[], UUID | None]
    connection_config: KafkaConfig = attrs.field(factory=KafkaConfig)
    max_cached_tenants: int = 100
    dsn_backend: str = attrs.field(default="Kafka", init=False)
    tenant_required_message: str = attrs.field(
        default="Tenant ID is required for routed Kafka access",
        init=False,
    )

    def transport_leg(self, creds: str) -> TransportLeg:
        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        policy = guard.policy_for(self.leg_target)

        return transport.leg(creds, self.connection_config, target=self.leg_target, policy=policy)

    def _admitted_legs(
        self, client: KafkaClient, legs: tuple[TransportLeg, ...]
    ) -> tuple[TransportLeg, ...]:
        # The client was admitted on the first bootstrap server that passed.
        opened = client.transport_leg

        return legs if opened is None else (opened,)

    async def initialize_client(self, tenant_id: UUID, creds: str) -> KafkaClient:
        client = KafkaClient()
        await client.initialize(
            creds,
            config=self.connection_config,
            transport_guard=self.transport_guard,
            transport_target=self.leg_target,
        )

        return client

    async def _rebind_client(
        self,
        client: KafkaClient,
        tenant_id: UUID,
        creds: str,
        guard: TransportGuard,
        target: str,
    ) -> KafkaClient:
        await client.initialize(
            creds,
            config=self.connection_config,
            transport_guard=guard,
            transport_target=target,
        )

        return client

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        async with self.client_scope() as inner:
            return await inner.health()

    # ....................... #

    async def send(
        self,
        topic: str,
        value: bytes,
        *,
        key: bytes | None = None,
        headers: Sequence[tuple[str, bytes]] | None = None,
        timestamp_ms: int | None = None,
    ) -> RecordMetadata:
        async with self.client_scope() as inner:
            return await inner.send(
                topic,
                value,
                key=key,
                headers=headers,
                timestamp_ms=timestamp_ms,
            )

    # ....................... #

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
        async with self.client_scope() as inner:
            return await inner.get_consumer(
                group=group,
                member=member,
                topics=topics,
                auto_offset_reset=auto_offset_reset,
                max_poll_records=max_poll_records,
                listener=listener,
            )

    # ....................... #

    async def discard_consumer(self, consumer: AIOKafkaConsumer) -> None:
        async with self.client_scope() as inner:
            await inner.discard_consumer(consumer)

    # ....................... #

    async def new_transient_consumer(
        self,
        *,
        group: str | None = None,
    ) -> AIOKafkaConsumer:
        async with self.client_scope() as inner:
            return await inner.new_transient_consumer(group=group)

    # ....................... #

    async def admin(self) -> AIOKafkaAdminClient:
        async with self.client_scope() as inner:
            return await inner.admin()

    # ....................... #

    def group_config(self) -> Mapping[str, object]:
        peeked = self._peek_client()

        if peeked is not None:
            return peeked.group_config()

        return {
            "auto_offset_reset": self.connection_config.auto_offset_reset,
            "max_poll_records": self.connection_config.max_poll_records,
        }
