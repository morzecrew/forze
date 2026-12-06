"""Redis client that resolves a DSN per tenant via :class:`~forze.application.contracts.secrets.SecretsPort`."""

from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import timedelta
from typing import (
    Any,
    final,
)
from uuid import UUID

import attrs
from redis.asyncio.client import Pipeline

from forze.application.contracts.secrets import SecretRef, SecretsPort
from forze.application.contracts.tenancy.routed_client_base import DsnRoutedTenantClientBase
from forze.application.contracts.transport import DEFAULT_TRANSPORT_GUARD, TransportLeg
from forze.base.primitives import JsonDict

from .. import transport
from .client import RedisClient
from .port import RedisClientPort
from .types import (
    RedisAutoClaimResponse,
    RedisPendingEntry,
    RedisPubSubMessage,
    RedisStreamResponse,
)
from .value_objects import RedisConfig

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class RoutedRedisClient(DsnRoutedTenantClientBase[RedisClient], RedisClientPort):
    """Routes each call to a lazily created :class:`RedisClient` for the current tenant.

    DSN strings are resolved via :meth:`SecretsPort.resolve_str` and
    ``secret_ref_for_tenant``. Use :func:`~forze.application.execution.lifecycle.builtin.routed_client_lifecycle_step`
    after registering the same instance under :data:`RedisClientDepKey`.
    """

    secrets: SecretsPort
    secret_ref_for_tenant: Callable[[UUID], SecretRef] | Mapping[UUID, SecretRef]
    tenant_provider: Callable[[], UUID | None]
    pool_config: RedisConfig = attrs.field(factory=RedisConfig)
    max_cached_tenants: int = 100
    dsn_backend: str = attrs.field(default="Redis", init=False)
    tenant_required_message: str = attrs.field(
        default="Tenant ID is required for routed Redis access",
        init=False,
    )

    def transport_leg(self, creds: str) -> TransportLeg:
        policy = (self.transport_guard or DEFAULT_TRANSPORT_GUARD).policy

        return transport.leg(
            creds, target=self.leg_target, options=transport.client_options(creds, policy)
        )

    async def initialize_client(self, tenant_id: UUID, creds: str) -> RedisClient:
        client = RedisClient()
        await client.initialize(
            creds,
            config=self.pool_config,
            transport_guard=self.transport_guard,
            transport_target=self.leg_target,
        )

        return client

    async def health(self) -> tuple[str, bool]:
        inner = await self._get_client()

        return await inner.health()

    # ....................... #

    def pipeline(self, *, transaction: bool = True) -> AbstractAsyncContextManager[Pipeline]:
        @asynccontextmanager
        async def _cm() -> AsyncGenerator[Pipeline]:
            inner = await self._get_client()

            async with inner.pipeline(transaction=transaction) as pipe:
                yield pipe

        return _cm()

    # ....................... #

    async def exists(self, key: str) -> bool:
        inner = await self._get_client()
        return await inner.exists(key)

    async def pttl(self, key: str) -> int | None:
        inner = await self._get_client()
        return await inner.pttl(key)

    async def pttl_raw_ms(self, key: str) -> int:
        inner = await self._get_client()
        return await inner.pttl_raw_ms(key)

    async def run_script(
        self,
        script: str,
        keys: Sequence[str],
        args: Sequence[Any],
    ) -> str:
        inner = await self._get_client()
        return await inner.run_script(script, keys, args)

    async def get(self, key: str) -> bytes | None:
        inner = await self._get_client()
        return await inner.get(key)

    async def mget(self, keys: Sequence[str]) -> list[bytes | None]:
        inner = await self._get_client()
        return await inner.mget(keys)

    async def scan(
        self,
        cursor: int = 0,
        *,
        match: str | None = None,
        count: int | None = None,
    ) -> tuple[int, list[str]]:
        inner = await self._get_client()
        return await inner.scan(cursor, match=match, count=count)

    async def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        inner = await self._get_client()
        return await inner.set(key, value, ex=ex, px=px, nx=nx, xx=xx)

    async def mset(
        self,
        mapping: Mapping[str, bytes | str],
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        inner = await self._get_client()
        return await inner.mset(mapping, ex=ex, px=px, nx=nx, xx=xx)

    async def delete(self, *keys: str) -> int:
        inner = await self._get_client()
        return await inner.delete(*keys)

    async def unlink(self, *keys: str) -> int:
        inner = await self._get_client()
        return await inner.unlink(*keys)

    async def expire(self, key: str, seconds: int, *, gt: bool = False) -> bool:
        inner = await self._get_client()
        return await inner.expire(key, seconds, gt=gt)

    async def incr(self, key: str, by: int = 1) -> int:
        inner = await self._get_client()
        return await inner.incr(key, by)

    async def decr(self, key: str, by: int = 1) -> int:
        inner = await self._get_client()
        return await inner.decr(key, by)

    async def reset(self, key: str, value: int) -> int:
        inner = await self._get_client()
        return await inner.reset(key, value)

    async def publish(self, channel: str, message: bytes | str) -> int:
        inner = await self._get_client()
        return await inner.publish(channel, message)

    async def subscribe(
        self,
        channels: Sequence[str],
        *,
        timeout: timedelta | None = None,
    ) -> AsyncGenerator[RedisPubSubMessage]:
        inner = await self._get_client()
        async for msg in inner.subscribe(channels, timeout=timeout):
            yield msg

    async def track_invalidations(
        self,
        *,
        prefixes: Sequence[str],
        on_keys: Callable[[Sequence[str]], None],
        on_reset: Callable[[], None],
        on_end: Callable[[], None] | None = None,
        live_within: timedelta | None = None,
    ) -> Callable[[], Awaitable[None]] | None:
        # A tracking subscription outlives any single request, but the routed
        # client picks its endpoint per *current tenant* — a long-lived stream
        # bound to one tenant's Redis would silently miss every other tenant's
        # invalidations. Unsupported by design; subscribers keep their TTL
        # backstop.
        return None

    async def xadd(
        self,
        stream: str,
        data: JsonDict,
        *,
        id: str = "*",
        maxlen: int | None = None,
        approx: bool = True,
        nomkstream: bool = False,
        minid: str | None = None,
        limit: int | None = None,
    ) -> str:
        inner = await self._get_client()
        return await inner.xadd(
            stream,
            data,
            id=id,
            maxlen=maxlen,
            approx=approx,
            nomkstream=nomkstream,
            minid=minid,
            limit=limit,
        )

    async def xadd_many(
        self,
        entries: Sequence[tuple[str, JsonDict]],
        *,
        maxlen: int | None = None,
        approx: bool = True,
    ) -> list[str]:
        inner = await self._get_client()
        return await inner.xadd_many(entries, maxlen=maxlen, approx=approx)

    async def xread(
        self,
        streams: dict[str, str],
        *,
        count: int | None = None,
        block_ms: int | None = None,
    ) -> RedisStreamResponse:
        inner = await self._get_client()
        return await inner.xread(streams, count=count, block_ms=block_ms)

    async def xdel(self, stream: str, ids: Sequence[str]) -> int:
        inner = await self._get_client()
        return await inner.xdel(stream, ids)

    async def xtrim_maxlen(
        self,
        stream: str,
        maxlen: int,
        *,
        approx: bool = True,
        limit: int | None = None,
    ) -> int:
        inner = await self._get_client()
        return await inner.xtrim_maxlen(stream, maxlen, approx=approx, limit=limit)

    async def xtrim_minid(
        self,
        stream: str,
        minid: str,
        *,
        approx: bool = True,
        limit: int | None = None,
    ) -> int:
        inner = await self._get_client()
        return await inner.xtrim_minid(stream, minid, approx=approx, limit=limit)

    async def xgroup_create(
        self,
        stream: str,
        group: str,
        *,
        id: str = "0-0",
        mkstream: bool = True,
    ) -> bool:
        inner = await self._get_client()
        return await inner.xgroup_create(stream, group, id=id, mkstream=mkstream)

    async def xlen(self, stream: str) -> int:
        inner = await self._get_client()
        return await inner.xlen(stream)

    async def xinfo_groups(self, stream: str) -> list[dict[str, object]]:
        inner = await self._get_client()
        return await inner.xinfo_groups(stream)

    async def xgroup_read(
        self,
        group: str,
        consumer: str,
        streams: dict[str, str],
        *,
        count: int | None = None,
        block_ms: int | None = None,
        noack: bool = False,
    ) -> RedisStreamResponse:
        inner = await self._get_client()
        return await inner.xgroup_read(
            group,
            consumer,
            streams,
            count=count,
            block_ms=block_ms,
            noack=noack,
        )

    async def xack(self, stream: str, group: str, ids: Sequence[str]) -> int:
        inner = await self._get_client()
        return await inner.xack(stream, group, ids)

    async def xautoclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int,
        start_id: str = "0-0",
        count: int | None = None,
    ) -> RedisAutoClaimResponse:
        inner = await self._get_client()
        return await inner.xautoclaim(
            stream,
            group,
            consumer,
            min_idle_ms=min_idle_ms,
            start_id=start_id,
            count=count,
        )

    async def xpending(
        self,
        stream: str,
        group: str,
        *,
        count: int,
        start_id: str = "-",
        end_id: str = "+",
    ) -> list[RedisPendingEntry]:
        inner = await self._get_client()
        return await inner.xpending(
            stream,
            group,
            count=count,
            start_id=start_id,
            end_id=end_id,
        )
