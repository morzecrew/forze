from collections import OrderedDict
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import final
from uuid import UUID

import attrs

from forze.base.exceptions import exc
from forze.base.primitives import GuardedLruRegistry, SimpleLruRegistry, monotonic

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TenantPoolStats:
    """Snapshot of a tenant pool registry's churn counters.

    The thrash signature to alert on: a sustained ``created`` rate while
    ``size == capacity`` — pools are being rebuilt for tenants the LRU just
    evicted, and every rebuild pays full connection establishment.
    """

    size: int
    """Live pools right now (guarded registries exclude draining entries)."""

    capacity: int
    """The registry's ``max_entries`` bound."""

    created: int
    """Cumulative successful pool creations."""

    disposed: int
    """Cumulative pool disposals (capacity evictions, rotations, shutdown)."""

    evicted_explicit: int
    """Cumulative explicit evictions (rotation signals, manual ``evict_tenant``)."""


# ....................... #


@attrs.define(slots=True)
class TenantClientRegistry[C, R]:
    """LRU pool keyed by tenant id with optional fingerprint dedup.

    When ``guarded=True``, the underlying :class:`~forze.base.primitives.GuardedLruRegistry`
    ``create`` callback must not call :meth:`use` for the same tenant (or deduplicated slot)
    while that tenant is being created — reentrant access raises
    :exc:`~forze.base.errors.exc.internal` instead of deadlocking.
    """

    max_entries: int
    """Maximum number of entries in the registry."""

    create: Callable[[UUID], Awaitable[C]]
    """Function to create a new client."""

    dispose: Callable[[C], Awaitable[None]]
    """Function to dispose a client."""

    guarded: bool = attrs.field(default=False, on_setattr=attrs.setters.frozen)
    """Whether to use a guarded LRU registry underneath."""

    current_token: Callable[[], object] | None = None
    """The publication token in force now, when the pool fences entries by generation."""

    token_of: Callable[[C], object | None] | None = None
    """The publication token a client was confirmed under, or ``None`` when untracked."""

    # ....................... #

    __fingerprints: OrderedDict[UUID, R] = attrs.field(
        factory=OrderedDict,
        init=False,
        repr=False,
    )
    """LRU-bounded (to ``max_entries``) cache of per-tenant dedup fingerprints.

    Capped so it cannot grow without bound across the lifetime of a long-lived
    process; an evicted entry is simply recomputed on the tenant's next access.
    """

    __fingerprint_times: dict[UUID, float] = attrs.field(
        factory=dict,
        init=False,
        repr=False,
    )
    """Monotonic timestamps for cached fingerprints, used for optional TTL refresh."""

    __started: bool = attrs.field(default=False, init=False)
    __created_count: int = attrs.field(default=0, init=False, repr=False)
    __disposed_count: int = attrs.field(default=0, init=False, repr=False)
    __evicted_explicit_count: int = attrs.field(default=0, init=False, repr=False)

    __registry: GuardedLruRegistry[UUID, C, R] | SimpleLruRegistry[UUID, C, R] = attrs.field(
        init=False, repr=False
    )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.max_entries < 1:
            raise exc.configuration("max_entries must be at least 1")

        registry_cls = (
            GuardedLruRegistry[UUID, C, R] if self.guarded else SimpleLruRegistry[UUID, C, R]
        )

        self.__registry = registry_cls(
            max_entries=self.max_entries,
            create=self._counted_create,
            dispose=self._counted_dispose,
            dedup_key=lambda tid: self.__fingerprints[tid],
            publishable=self._publishable,
        )

    # ....................... #

    def _publishable(self, client: C) -> bool:
        if self.current_token is None or self.token_of is None:
            return True

        return self.token_of(client) == self.current_token()

    # ....................... #

    async def _counted_create(self, tenant_id: UUID) -> C:
        client = await self.create(tenant_id)
        # Incremented after `create` returns, so failed attempts don't count.
        self.__created_count += 1

        return client

    # ....................... #

    async def _counted_dispose(self, client: C) -> None:
        await self.dispose(client)
        # Incremented after `dispose` returns, so failed disposals don't count.
        self.__disposed_count += 1

    # ....................... #

    def stats(self) -> TenantPoolStats:
        """Best-effort snapshot of pool churn counters (no lock).

        A sustained ``created`` rate while ``size == capacity`` means LRU
        thrash: pools rebuilt for tenants just evicted, each rebuild paying
        full connection establishment.
        """

        return TenantPoolStats(
            size=self.__registry.size,
            capacity=self.max_entries,
            created=self.__created_count,
            disposed=self.__disposed_count,
            evicted_explicit=self.__evicted_explicit_count,
        )

    # ....................... #

    async def startup(self) -> None:
        self.__started = True

    # ....................... #

    async def close(self) -> None:
        await self.__registry.close_all()
        self.__fingerprints.clear()
        self.__fingerprint_times.clear()
        self.__started = False

    # ....................... #

    async def evict(self, tenant_id: UUID) -> None:
        self.__evicted_explicit_count += 1
        self.__fingerprints.pop(tenant_id, None)
        self.__fingerprint_times.pop(tenant_id, None)
        await self.__registry.evict(tenant_id)

    async def evict_all(self) -> None:
        """Evict every tenant's client; one in use is disposed when its last use ends.

        A tenant whose client is still being built keeps its entry, so the client lands where
        the tenant's next access, and the next eviction, find it. Under a publication token, a
        client confirmed under the token in force now is kept: it was admitted after the change
        that started this eviction.
        """

        for tenant_id in self.__registry.cached_keys():
            value = self.__registry.peek(tenant_id)

            if value is None:
                continue

            # Read the token per tenant: an overlapping sweep may have advanced it since
            # this one started, and a client confirmed under that newer token stays.
            if (
                self.current_token is not None
                and self.token_of is not None
                and self.token_of(value) == self.current_token()
            ):
                continue

            await self.evict(tenant_id)

    # ....................... #

    def cached_tenant_ids(self) -> tuple[UUID, ...]:
        """Best-effort snapshot of tenants with cached credentials (no lock).

        Fingerprints are set before pool creation and dropped on eviction, so this
        tracks exactly the tenants a rotation signal could affect — the hot-reload
        binder recomputes each one's ref against a changed secret and evicts matches.
        """

        return tuple(self.__fingerprints)

    # ....................... #

    def set_fingerprint(self, tenant_id: UUID, fingerprint: R) -> None:
        """Call before first get/create so dedup_key is defined."""

        self.__fingerprints[tenant_id] = fingerprint
        self.__fingerprints.move_to_end(tenant_id)
        self.__fingerprint_times[tenant_id] = monotonic()

        while len(self.__fingerprints) > self.max_entries:
            evicted, _ = self.__fingerprints.popitem(last=False)
            self.__fingerprint_times.pop(evicted, None)

    # ....................... #

    def get_fingerprint(self, tenant_id: UUID) -> R | None:
        fingerprint = self.__fingerprints.get(tenant_id)

        if fingerprint is not None:
            self.__fingerprints.move_to_end(tenant_id)

        return fingerprint

    # ....................... #

    def is_fingerprint_expired(self, tenant_id: UUID, ttl: timedelta) -> bool:
        """Whether *tenant_id*'s cached fingerprint is older than *ttl*.

        Returns ``True`` when no timestamp is recorded (treat as expired).
        """

        stamped = self.__fingerprint_times.get(tenant_id)

        return stamped is None or (monotonic() - stamped) > ttl.total_seconds()

    # ....................... #

    def peek(self, tenant_id: UUID) -> C | None:
        """Return a cached client without LRU touch (best-effort, no lock)."""

        return self.__registry.peek(tenant_id)

    # ....................... #

    def held_tenants(self) -> list[UUID]:
        """The tenants this context's open :meth:`use` scopes hold, innermost first.

        Empty on a simple registry, which holds no leases.
        """

        if isinstance(self.__registry, GuardedLruRegistry):
            return self.__registry.held_keys()

        return []

    # ....................... #

    def require_started(self) -> None:
        if not self.__started:
            raise exc.internal("Tenant client registry is not started")

    # ....................... #

    async def get(self, tenant_id: UUID) -> C:
        """Unleased access to *tenant_id*'s client (simple registries only).

        A guarded registry exists to drain a client only after its scopes exit;
        handing out an unleased reference would defeat that, so use :meth:`use`
        (which works in **both** modes) instead.
        """

        self.require_started()

        if isinstance(self.__registry, GuardedLruRegistry):
            raise exc.internal(
                "Unleased get() would bypass the guarded registry's eviction "
                "lease; use use() instead (it works in both registry modes)",
            )

        return await self.__registry.get_or_create(tenant_id)

    # ....................... #

    @asynccontextmanager
    async def use(self, tenant_id: UUID) -> AsyncGenerator[C]:
        """Scoped access to *tenant_id*'s client — works in **both** registry modes.

        On a guarded registry the scope holds a lease: a concurrent eviction
        (rotation signal, LRU overflow) drains the client only after the scope
        exits. Inside that scope, a nested ``use`` for the same tenant gets the same
        client, even while it drains, so a call nested in a transaction or a held lock
        never waits for its own scope; a caller outside it waits for the replacement.
        On a simple registry there is no lease — the client is handed out
        as-is, and a concurrent eviction disposes it mid-use, exactly the exposure
        :meth:`get` already has. Callers that need the lease opt in with
        ``guarded=True``; the access pattern stays the same either way.
        """

        self.require_started()

        if isinstance(self.__registry, SimpleLruRegistry):
            yield await self.__registry.get_or_create(tenant_id)
            return

        async with self.__registry.use(tenant_id) as client:
            yield client
