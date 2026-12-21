"""Postgres client that resolves a DSN per tenant via :class:`AsyncSecretsPort`."""

from __future__ import annotations

import asyncio
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import (
    Any,
    Literal,
    overload,
)
from uuid import UUID

import attrs
from psycopg import AsyncConnection
from psycopg.abc import Params, QueryNoTemplate

from forze.application.contracts.secrets import SecretRef, SecretsPort
from forze.application.contracts.tenancy.routed_client_base import (
    DsnRoutedTenantClientBase,
)
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict

from .. import transport
from .client import PostgresClient
from .port import PostgresClientPort
from .types import RowFactory
from .value_objects import (
    DeadlinePushdownPolicy,
    PostgresConfig,
    PostgresTransactionOptions,
)

# ----------------------- #

RouteWatch = Callable[[str], None]
"""Called with the DSN of a per-tenant pool a :class:`RoutedPostgresClient` opened or closed."""

TENANT_CHANGED_IN_TRANSACTION_CODE = "postgres_tenant_changed_in_transaction"
"""A routed call for another ambient tenant while a tenant's transaction is open."""


@attrs.define(slots=True, kw_only=True)
class RoutedPostgresClient(DsnRoutedTenantClientBase[PostgresClient], PostgresClientPort):
    """Routes each call to a lazily created :class:`PostgresClient` for the current tenant.

    The tenant is read from ``tenant_provider`` (typically
    :meth:`forze.application.execution.context.ExecutionContext.inv_ctx.get_tenant`).
    DSN strings are loaded via :meth:`SecretsPort.resolve_str` using
    ``secret_ref_for_tenant``.

    Call :meth:`startup` during application startup (see
    :func:`~forze_postgres.execution.lifecycle.pool.routed_postgres_lifecycle_step`)
    before use. Call :meth:`close` on shutdown to drain all per-tenant pools.

    LRU eviction never closes a pool that still has in-flight routed operations:
    evicted tenants move to a draining set until the last in-flight use of that pool
    finishes, then the pool is closed and the tenant slot may be recreated. Routed calls
    nested in a scope (a transaction, a bound connection, a detached scope, a session
    lock) keep using the scope's pool while it drains; calls from outside the scope wait
    for the replacement.

    :meth:`_create_client` must not perform routed Postgres calls for the same tenant
    while that tenant's pool is being created (reentrant :meth:`use` raises
    :exc:`~forze.base.errors.exc.internal`).
    """

    secrets: SecretsPort
    """Backend used to resolve connection strings."""

    secret_ref_for_tenant: Callable[[UUID], SecretRef] | Mapping[UUID, SecretRef]
    """Build a :class:`SecretRef` for a tenant's database DSN."""

    tenant_provider: Callable[[], UUID | None]
    """Return the current tenant id (or ``None`` if unauthenticated)."""

    pool_config: PostgresConfig = attrs.field(factory=PostgresConfig)
    """Pool configuration applied to each per-tenant :class:`PostgresClient`."""

    acquire_timeout: timedelta = attrs.field(default=timedelta(seconds=5))  # pyright: ignore[reportIncompatibleMethodOverride]
    """Pool checkout timeout passed to each inner client."""

    max_cached_tenants: int = 100
    """Maximum number of tenant pools to retain; LRU eviction closes overflow pools."""

    guarded: bool = attrs.field(default=True, init=False)
    dsn_backend: str = attrs.field(default="database", init=False)
    tenant_required_message: str = attrs.field(
        default="Tenant ID is required for routed Postgres access",
        init=False,
    )

    _gather_sem: asyncio.Semaphore | None = attrs.field(default=None, init=False)

    _route_dsns: dict[int, str] = attrs.field(factory=dict, init=False, repr=False)
    """Each open per-tenant pool's DSN, keyed by the pool's ``id``."""

    _route_watchers: dict[object, tuple[RouteWatch, RouteWatch]] = attrs.field(
        factory=dict, init=False, repr=False
    )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        if self.acquire_timeout.total_seconds() <= 0:
            raise exc.configuration("Acquire timeout must be positive")

    # ....................... #

    async def startup(
        self,
        *,
        transport_guard: TransportGuard | None = None,
        transport_target: str | None = None,
    ) -> None:
        """Mark the client as ready (idempotent)."""

        cfg = self.pool_config
        lim = (
            cfg.max_concurrent_queries
            if cfg.max_concurrent_queries is not None
            else max(1, cfg.max_size - cfg.pool_headroom)
        )
        self._gather_sem = asyncio.Semaphore(lim)
        await super().startup(transport_guard=transport_guard, transport_target=transport_target)

    # ....................... #

    async def close(self) -> None:
        """Close all per-tenant pools and reset startup state."""

        await super().close()
        self._gather_sem = None

    def transport_leg(self, creds: str) -> TransportLeg:
        policy = (self.transport_guard or DEFAULT_TRANSPORT_GUARD).policy

        return transport.leg(transport.apply(creds, policy), target=self.leg_target)

    async def initialize_client(self, tenant_id: UUID, creds: str) -> PostgresClient:
        client = PostgresClient()
        await client.initialize(
            creds,
            config=self.pool_config,
            acquire_timeout=self.acquire_timeout,
            transport_guard=self.transport_guard,
            transport_target=self.leg_target,
        )
        self._route_dsns[id(client)] = creds

        for opened, _closed in list(self._route_watchers.values()):
            opened(creds)

        return client

    async def _rebind_client(
        self,
        client: PostgresClient,
        tenant_id: UUID,
        creds: str,
        guard: TransportGuard,
        target: str,
    ) -> PostgresClient:
        # libpq fixes its conninfo when the pool opens, so the pool is rebuilt, not reconfigured.
        return await self.initialize_client(tenant_id, creds)

    # ....................... #

    async def _dispose_client(self, client: PostgresClient) -> None:
        try:
            await super()._dispose_client(client)

        finally:
            # Only now, so a watch begun while the pool closes still hears it open, and its
            # close balances that.
            dsn = self._route_dsns.pop(id(client), None)

            if dsn is not None:
                for _opened, closed in list(self._route_watchers.values()):
                    closed(dsn)

    # ....................... #

    def watch_routes(self, opened: RouteWatch, closed: RouteWatch) -> Callable[[], None]:
        """Hear the per-tenant pools this client opens and disposes, by their DSN.

        *opened* is called at once for each pool open now, then as each one opens; *closed*
        as each one is disposed, evicted or drained. Tenants that share a database open a
        pool each, so a DSN can open more than once before it closes. Both run on the event
        loop, inside the routed call that caused them, so they must not block.

        :returns: a callable that stops the watch.
        """

        token = object()
        self._route_watchers[token] = (opened, closed)

        for dsn in list(self._route_dsns.values()):
            opened(dsn)

        def unwatch() -> None:
            self._route_watchers.pop(token, None)

        return unwatch

    @asynccontextmanager
    async def client_scope(self, tenant_id: UUID | None = None) -> AsyncGenerator[PostgresClient]:
        """The tenant's inner client, refusing another ambient tenant inside an open transaction.

        A scope keeps its tenant's client for every call nested in it, but only for that tenant:
        a call made after the ambient tenant changed would reach the other tenant's database,
        outside the open transaction, and commit there on its own. Naming *tenant_id* is a
        deliberate choice and is not refused.

        :raises CoreException: ``internal`` coded ``postgres_tenant_changed_in_transaction``.
        """

        if tenant_id is None:
            tenant_id = self._require_tenant_id()

            for held in self._pool.held_tenants():
                client = self._pool.peek(held)

                if held != tenant_id and client is not None and client.is_in_transaction():
                    raise exc.internal(
                        "The ambient tenant changed while another tenant's Postgres transaction "
                        "is open; finish the transaction before switching tenants.",
                        code=TENANT_CHANGED_IN_TRANSACTION_CODE,
                    )

        async with super().client_scope(tenant_id) as inner:
            yield inner

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        async with self.client_scope() as inner:
            return await inner.health()

    # ....................... #

    def is_in_transaction(self) -> bool:
        """Return whether the inner client for the current tenant is in a transaction.

        Best-effort: reads routing dicts without locking and may race with eviction
        or first-time client creation; treat as a hint for diagnostics rather than a
        strict mutex over tenant routing.
        """

        tid = self.tenant_provider()

        if tid is None:
            return False

        client = self._pool.peek(tid)

        return False if client is None else client.is_in_transaction()

    # ....................... #

    def query_concurrency_limit(self) -> int:
        tid = self.tenant_provider()

        if tid is not None:
            client = self._pool.peek(tid)

            if client is not None:
                return client.query_concurrency_limit()

        cfg = self.pool_config

        if cfg.max_concurrent_queries is not None:
            return cfg.max_concurrent_queries

        return max(1, cfg.max_size - cfg.pool_headroom)

    # ....................... #

    def deadline_pushdown(self) -> DeadlinePushdownPolicy | None:
        # Deployment-global policy (same for every tenant): read the shared pool config.
        cfg = self.pool_config

        if not cfg.push_invocation_deadline:
            return None

        return DeadlinePushdownPolicy(statement_timeout_cap=cfg.statement_timeout)

    # ....................... #

    def gather_concurrency_semaphore(self) -> asyncio.Semaphore:
        if self._gather_sem is None:
            self._pool.require_started()

        if self._gather_sem is None:
            raise exc.internal("Tenant client registry is not started")

        return self._gather_sem

    # ....................... #

    def require_transaction(self) -> None:
        tid = self.tenant_provider()

        if tid is None:
            raise exc.internal("Transactional context is required")

        client = self._pool.peek(tid)

        if client is None:
            raise exc.internal("Transactional context is required")

        client.require_transaction()

    # ....................... #

    @asynccontextmanager
    async def bound_connection(self) -> AsyncGenerator[AsyncConnection]:
        async with self.client_scope() as inner, inner.bound_connection() as conn:
            yield conn

    # ....................... #

    @asynccontextmanager
    async def transaction(
        self,
        *,
        options: PostgresTransactionOptions | None = None,
    ) -> AsyncGenerator[AsyncConnection | None]:
        async with (
            self.client_scope() as inner,
            inner.transaction(options=options) as conn,
        ):
            yield conn

    # ....................... #

    @asynccontextmanager
    async def detached(self) -> AsyncGenerator[None]:
        async with self.client_scope() as inner, inner.detached():
            yield

    # ....................... #

    @asynccontextmanager
    async def local_settings(self, values: Mapping[str, str]) -> AsyncGenerator[None]:
        async with self.client_scope() as inner, inner.local_settings(values):
            yield

    # ....................... #

    async def carry_local_settings(self, values: Mapping[str, str]) -> None:
        async with self.client_scope() as inner:
            await inner.carry_local_settings(values)

    # ....................... #

    async def advisory_xact_lock(self, key: int, *, shared: bool = False) -> None:
        async with self.client_scope() as inner:
            await inner.advisory_xact_lock(key, shared=shared)

    # ....................... #

    @asynccontextmanager
    async def advisory_session_lock(
        self,
        key: int,
        *,
        shared: bool = False,
    ) -> AsyncGenerator[None]:
        async with self.client_scope() as inner, inner.advisory_session_lock(key, shared=shared):
            yield

    # ....................... #

    @overload
    async def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: Literal[False] = False,
    ) -> None: ...

    @overload
    async def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: Literal[True],
    ) -> int: ...

    async def execute(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        return_rowcount: bool = False,
    ) -> int | None:
        async with self.client_scope() as inner:
            if return_rowcount:
                return await inner.execute(query, params, return_rowcount=True)

            await inner.execute(query, params, return_rowcount=False)

            return None

    # ....................... #

    async def execute_many(
        self,
        query: QueryNoTemplate,
        params: Sequence[Params],
    ) -> None:
        async with self.client_scope() as inner:
            await inner.execute_many(query, params)

    # ....................... #

    async def copy_rows(
        self,
        target: tuple[str, str],
        columns: Sequence[str],
        rows: Iterable[Sequence[Any]] | AsyncIterable[Sequence[Any]],
        *,
        binary: bool = False,
        column_types: Sequence[str] | None = None,
    ) -> int:
        """Bulk-load into the active tenant's database — see :meth:`PostgresClient.copy_rows`.

        The scope is held for the whole load, so a streaming ``rows`` iterator is consumed
        against the tenant bound when the copy started and cannot drift to another.
        """

        async with self.client_scope() as inner:
            return await inner.copy_rows(
                target,
                columns,
                rows,
                binary=binary,
                column_types=column_types,
            )

    # ....................... #

    @overload
    async def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["dict"] = "dict",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> list[JsonDict]: ...

    @overload
    async def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["tuple"] = "tuple",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> list[tuple[Any, ...]]: ...

    async def fetch_all(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: RowFactory = "dict",
        commit: bool = False,
        prepare: bool | None = None,
    ) -> list[JsonDict] | list[tuple[Any, ...]]:
        async with self.client_scope() as inner:
            return await inner.fetch_all(
                query,
                params,
                row_factory=row_factory,
                commit=commit,
                prepare=prepare,
            )

    # ....................... #

    async def fetch_all_scoped(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        statement_timeout: timedelta | None = None,
        search_path: str | None = None,
    ) -> list[JsonDict]:
        async with self.client_scope() as inner:
            return await inner.fetch_all_scoped(
                query,
                params,
                statement_timeout=statement_timeout,
                search_path=search_path,
            )

    # ....................... #

    async def fetch_all_batched(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        batch_size: int = 2000,
        row_factory: RowFactory = "dict",
        commit: bool = False,
        local_settings: Mapping[str, str] | None = None,
        before: Callable[[], Awaitable[object]] | None = None,
    ) -> AsyncGenerator[list[JsonDict] | list[tuple[Any, ...]]]:
        async with self.client_scope() as inner:
            async for chunk in inner.fetch_all_batched(
                query,
                params,
                batch_size=batch_size,
                row_factory=row_factory,
                commit=commit,
                local_settings=local_settings,
                before=before,
            ):
                yield chunk

    # ....................... #

    @overload
    async def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["dict"] = "dict",
        commit: bool = False,
    ) -> JsonDict | None: ...

    @overload
    async def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: Literal["tuple"] = "tuple",
        commit: bool = False,
    ) -> tuple[Any, ...] | None: ...

    async def fetch_one(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        row_factory: RowFactory = "dict",
        commit: bool = False,
    ) -> JsonDict | tuple[Any, ...] | None:
        async with self.client_scope() as inner:
            return await inner.fetch_one(
                query,
                params,
                row_factory=row_factory,
                commit=commit,
            )

    # ....................... #

    async def fetch_value(
        self,
        query: QueryNoTemplate,
        params: Params | None = None,
        *,
        default: Any = None,
    ) -> Any:
        async with self.client_scope() as inner:
            return await inner.fetch_value(query, params, default=default)
