"""Postgres-backed distributed lock: a lease row per key, with a fencing counter that lasts."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final, final

import attrs
from psycopg import sql

from forze.application.contracts.dlock import (
    FENCE_MAX_VALUE,
    AcquiredLock,
    DistributedLockCapabilities,
    DistributedLockCommandPort,
    DistributedLockQueryPort,
    DistributedLockSpec,
    FenceAdvancing,
    FencingAware,
    fence_exhausted,
    validate_fence_past,
)
from forze.application.contracts.tenancy import TenancyMixin
from forze_postgres.execution.deps.configs.dlock import PostgresDistributedLockConfig
from forze_postgres.kernel.client import PostgresClientPort
from forze_postgres.kernel.gateways.base import PostgresQualifiedName
from forze_postgres.kernel.relation import resolve_postgres_qname

# ----------------------- #

_NO_TENANT: Final[str] = ""
"""Stored ``tenant_id`` when no tenant is bound — the primary key column cannot hold ``NULL``."""

_KEY: Final[str] = "lock_route = {route} AND tenant_id = {tenant} AND lock_key = {key}"
"""The row of one lock key, as every statement but the upserts finds it."""

_LIVE: Final[str] = "owner IS NOT NULL AND expires_at > clock_timestamp()"
"""A lease that is held and has not lapsed, by the database's clock."""

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresDistributedLockAdapter(
    DistributedLockCommandPort,
    DistributedLockQueryPort,
    FencingAware,
    FenceAdvancing,
    TenancyMixin,
):
    """Postgres implementation of the distributed lock command and query ports.

    One row per ``(lock_route, tenant_id, lock_key)`` holds the lease's owner, when it lapses
    and the key's fencing counter. The application applies the table, declared by
    :func:`forze_postgres.adapters.store_schema.dlock_shape`, which ``forze schema sql``
    prints. ``lock_route`` is the spec's name, so several lock specs may share one table, and
    ``tenant_id`` is ``''`` when no tenant is bound.

    Every operation is one statement on a **detached** connection, never the caller's
    transaction: a lease taken inside a transaction that rolls back is still held, and
    another process sees it at once. Leases run on the database's clock, read when the row
    is processed (``clock_timestamp()``), so the nodes' clocks do not matter.

    A release clears the owner and keeps the row, so the fencing counter only rises, across
    releases, expiries and restarts. It is as durable as the table: unlike Redis, a restart
    of the database does not lose it, so :meth:`advance_fence` is only needed to move the
    counter past a fence a store took from another backend.
    """

    client: PostgresClientPort
    config: PostgresDistributedLockConfig
    spec: DistributedLockSpec
    """Specification for the distributed lock."""

    # ....................... #

    def capabilities(self) -> DistributedLockCapabilities:
        return DistributedLockCapabilities(fencing_tokens=True, fence_advance=True)

    # ....................... #

    async def _table(self) -> PostgresQualifiedName:
        # Namespace tier: a per-tenant relation resolves with the bound tenant even when the
        # route is not tagged-tier tenant_aware (see the counter adapter).
        return await resolve_postgres_qname(self.config.relation, self._tenant_id_for_resolve())

    # ....................... #

    def _params(self, key: str, **extra: Any) -> dict[str, Any]:
        # Tagged-tier isolation lives in the primary key, so two tenants never share a lease.
        tenant_id = self.require_tenant_if_aware()

        return {
            "route": str(self.spec.name),
            "tenant": str(tenant_id) if tenant_id is not None else _NO_TENANT,
            "key": key,
            **extra,
        }

    # ....................... #

    async def _statement(self, template: str) -> sql.Composed:
        table = await self._table()

        return sql.SQL(template).format(
            table=table.ident(),
            where=sql.SQL(_KEY).format(
                route=sql.Placeholder("route"),
                tenant=sql.Placeholder("tenant"),
                key=sql.Placeholder("key"),
            ),
            live=sql.SQL(_LIVE),
            route=sql.Placeholder("route"),
            tenant=sql.Placeholder("tenant"),
            key=sql.Placeholder("key"),
            owner=sql.Placeholder("owner"),
            # Elapsed seconds: an interval carrying days would add calendar days in the
            # session's time zone, so a lease across a DST change would be an hour off.
            ttl=sql.SQL("make_interval(secs => {})").format(sql.Placeholder("ttl")),
            past=sql.Placeholder("past"),
            max=sql.Placeholder("max"),
        )

    # ....................... #

    async def _value(self, template: str, params: dict[str, Any]) -> Any:
        stmt = await self._statement(template)

        async with self.client.detached():
            row = await self.client.fetch_one(stmt, params, row_factory="tuple", commit=True)

        return None if row is None else row[0]

    # ....................... #

    async def is_locked(self, key: str) -> bool:
        found = await self._value(
            "SELECT 1 FROM {table} WHERE {where} AND {live}", self._params(key)
        )

        return found is not None

    # ....................... #

    async def get_owner(self, key: str) -> str | None:
        return await self._value(
            "SELECT owner FROM {table} WHERE {where} AND {live}", self._params(key)
        )

    # ....................... #

    async def get_ttl(self, key: str) -> timedelta | None:
        # One reading of the clock for the filter and the difference, so a lease lapsing
        # between two readings is not reported live with a negative remainder.
        return await self._value(
            "SELECT expires_at - clock.at FROM {table}, (SELECT clock_timestamp() AS at) AS clock "
            "WHERE {where} AND owner IS NOT NULL AND expires_at > clock.at",
            self._params(key),
        )

    # ....................... #

    async def acquire(self, key: str, owner: str) -> AcquiredLock | None:
        """Take the lease if it is free or lapsed, and draw the next fencing token.

        One upsert: a new key starts at token 1, and a free or lapsed row takes the owner, a
        fresh lifetime and its counter plus one. A live lease, the owner's own included, is
        left alone and the call returns ``None``. A counter at :data:`FENCE_MAX_VALUE` is
        left alone too, and the refusal names it.
        """

        params = self._params(
            key, owner=owner, ttl=self.spec.ttl.total_seconds(), max=FENCE_MAX_VALUE
        )
        token = await self._value(
            "INSERT INTO {table} AS cur (lock_route, tenant_id, lock_key, owner, expires_at, fence) "
            "VALUES ({route}, {tenant}, {key}, {owner}, clock_timestamp() + {ttl}, 1) "
            "ON CONFLICT (lock_route, tenant_id, lock_key) DO UPDATE "
            "SET owner = EXCLUDED.owner, expires_at = clock_timestamp() + {ttl}, "
            "fence = cur.fence + 1 "
            "WHERE (cur.owner IS NULL OR cur.expires_at <= clock_timestamp()) "
            "AND cur.fence < {max} "
            "RETURNING fence",
            params,
        )

        if token is not None:
            return AcquiredLock(key=key, owner=owner, token=int(token))

        # Refused: either held, or free with the counter at the ceiling.
        exhausted = await self._value(
            "SELECT 1 FROM {table} WHERE {where} AND fence >= {max} AND NOT ({live})", params
        )

        if exhausted is not None:
            raise fence_exhausted(key)

        return None

    # ....................... #

    async def advance_fence(self, key: str, *, past: int) -> int:
        """Move the key's fencing counter to at least ``past``, creating a free row if needed.

        ``GREATEST`` never lowers the counter, so racing calls settle on the largest value,
        and a held lease keeps its owner and its lifetime.
        """

        validate_fence_past(past)

        fence = await self._value(
            "INSERT INTO {table} AS cur (lock_route, tenant_id, lock_key, fence) "
            "VALUES ({route}, {tenant}, {key}, {past}) "
            "ON CONFLICT (lock_route, tenant_id, lock_key) DO UPDATE "
            "SET fence = GREATEST(cur.fence, EXCLUDED.fence) "
            "RETURNING fence",
            self._params(key, past=past),
        )

        return int(fence)

    # ....................... #

    async def release(self, key: str, owner: str) -> bool:
        """Free a live lease *owner* holds; the row and its counter stay."""

        released = await self._value(
            "UPDATE {table} SET owner = NULL, expires_at = NULL "
            "WHERE {where} AND {live} AND owner = {owner} RETURNING 1",
            self._params(key, owner=owner),
        )

        return released is not None

    # ....................... #

    async def reset(self, key: str, owner: str) -> bool:
        """Give a live lease *owner* holds a fresh lifetime; the token does not change."""

        extended = await self._value(
            "UPDATE {table} SET expires_at = clock_timestamp() + {ttl} "
            "WHERE {where} AND {live} AND owner = {owner} RETURNING 1",
            self._params(key, owner=owner, ttl=self.spec.ttl.total_seconds()),
        )

        return extended is not None
