"""Postgres transactional outbox store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from contextvars import ContextVar
from datetime import datetime, timedelta
from typing import Any, final
from uuid import UUID

import attrs
from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from forze.application.contracts.outbox import (
    OutboxAdminPort,
    OutboxClaim,
    OutboxDepth,
    OutboxPassBudget,
    OutboxQueryPort,
    OutboxSpec,
    OutboxStatus,
    StagedOutboxEntry,
    TransactionalOutboxPasses,
    check_retry_due,
    reclaim_bound,
)
from forze.application.contracts.querying import QueryValueCaster
from forze.application.contracts.tenancy import TenancyMixin
from forze.base.exceptions import exc
from forze.base.primitives import HlcTimestamp, advisory_lock_key, uuid7
from forze_postgres.execution.deps.configs.outbox import PostgresOutboxConfig
from forze_postgres.kernel.client import PostgresClientPort
from forze_postgres.kernel.gateways.base import PostgresQualifiedName
from forze_postgres.kernel.relation import resolve_postgres_qname

# ----------------------- #

_RETRY_DUE = sql.SQL(
    "COALESCE(%(available_at)s::timestamptz, "
    "statement_timestamp() + make_interval(secs => %(available_in)s::double precision))"
)
"""A retry's due time: the instant given, or the delay given on the database clock.

The delay goes in as seconds, so it is elapsed time: a day-based interval would be added in
the session's time zone, where a day across a DST change is 23 or 25 hours long."""

# ----------------------- #

_IN_ORDER_ROUTE: ContextVar[str | None] = ContextVar("forze_outbox_in_order_route", default=None)
"""The route whose in-order pass is open in this context, for its claims to read."""


def _whole_ms(duration: timedelta) -> int:
    """*duration* in whole milliseconds, rounded up: Postgres reads ``0`` as no limit."""

    return -(-duration // timedelta(milliseconds=1))


def _as_uuids(ids: Sequence[UUID]) -> list[UUID]:
    """*ids* as ``UUID``s for a binary ``uuid[]``, which psycopg will not build from a list that
    mixes ``UUID`` and ``str``; a malformed ``str`` is ``precondition``."""

    return [QueryValueCaster.as_uuid(pk) for pk in ids]


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresOutboxStore[M: BaseModel](
    TenancyMixin, OutboxQueryPort, OutboxAdminPort, TransactionalOutboxPasses
):
    """Postgres-backed outbox persistence, query, and admin port.

    **Delivery model — at-least-once.** :meth:`claim_pending` moves rows to ``processing``
    under ``FOR UPDATE SKIP LOCKED`` and there is no fence token: a relay that is merely
    slow can have its rows reclaimed by :meth:`reclaim_stale_processing` and both may
    publish. This is intentional — the consumer's inbox dedup makes the *effect*
    exactly-once, so a duplicate publish is tolerated rather than fenced.

    **Ordering.** ``ordering_key`` is *not* guaranteed FIFO under concurrent relays:
    ``SKIP LOCKED`` hands disjoint row sets to different relays, so two messages sharing an
    ``ordering_key`` can publish out of order. Per-key order is preserved only with a single
    relay (or a deployment that pins each ``ordering_key`` to one relay, e.g. partition
    affinity), and across a handover from one such relay to the next only with in-order
    passes, below. Within one relay's claim, rows are emitted in ``hlc``/``created_at``
    order.

    **Clock.** Every instant the store writes or compares is the database's
    ``statement_timestamp()``, so relays on hosts whose clocks disagree agree on when a claim
    went stale and a retry fell due. It is ``now()`` for a statement on its own, and stays
    the statement's own instant inside a caller's or a pass's transaction. Only an instant
    the caller passes in, a retry's ``available_at`` or a reclaim's ``older_than``, comes
    from elsewhere.

    **Schema.** The table and its claim index are declared once, by
    :func:`forze_postgres.adapters.store_schema.outbox_shape` for the route's config, which
    ``forze schema sql`` prints and ``forze schema diff`` checks.

    **Consume storage.** With ``storage="consume"`` a relay pass runs in one transaction
    (:meth:`pass_scope`). :meth:`claim_pending` locks its rows without updating them and
    refuses to run outside a transaction; :meth:`mark_published` deletes the rows, and the
    other marks match the locked ``pending`` rows. ``processing_at`` and ``published_at``
    are never written, and a row is never ``processing``, so nothing is left to reclaim
    after a relay dies: its transaction rolls back and the rows are pending again. With a
    ``delivery_log``, the delete also appends each row to it, in the same statement.

    **In-order passes.** ``pass_scope(in_order=True)`` also takes a transaction-scoped
    advisory lock on the route (and the tenant, when the outbox is tenant-aware) before the
    claim, so in-order passes of a route run one at a time: a pass waits, bounded by
    ``pass_statement_timeout``, for the one before it to commit or roll back, and never
    claims past the rows it held. Its claim breaks ``created_at`` ties by ``id`` before the
    limit, and stops at the first row still waiting out a retry rather than relay past it.
    It refuses to run inside a caller's transaction (``outbox_in_order_nested``). Only
    consume storage has them; ``outbox_pass_scope`` refuses the rest.
    """

    client: PostgresClientPort
    spec: OutboxSpec[M]
    config: PostgresOutboxConfig

    # ....................... #

    @property
    def transactional_passes(self) -> bool:
        return self.config.storage == "consume"

    # ....................... #

    def pass_scope(
        self, *, in_order: bool = False
    ) -> AbstractAsyncContextManager[OutboxPassBudget | None]:
        if not self.transactional_passes:
            return nullcontext(None)

        return self._consume_pass(in_order=in_order)

    # ....................... #

    @asynccontextmanager
    async def _consume_pass(self, *, in_order: bool) -> AsyncGenerator[OutboxPassBudget]:
        """Run a consume pass in a transaction on the client, bounded on both sides.

        Inside a caller's transaction this is a savepoint and sets nothing: ``SET LOCAL``
        would outlive the savepoint, staying in force for the rest of the caller's
        transaction and replacing any limits it had set. That caller owns the timeouts.

        A pass that owns its transaction tightens the session's timeouts and never loosens
        them: each becomes the stricter of the session's value and the pass's, where the
        session's ``0`` means no limit. ``pg_settings`` reports them in milliseconds,
        whatever unit they were set in.
        """

        config = self.config
        budget = OutboxPassBudget(
            deadline=asyncio.get_running_loop().time() + config.pass_deadline.total_seconds()
        )
        owns_root = not self.client.is_in_transaction()

        if in_order and not owns_root:
            # Nested, a row the pass parks is not durable until the caller commits, and a
            # second in-order pass in the same transaction holds the route already: it would
            # relay past that row, and the caller's rollback would put the row back behind.
            raise exc.precondition(
                f"Outbox route {str(self.spec.name)!r}: an in-order pass runs in a "
                "transaction of its own, not inside the caller's",
                code="outbox_in_order_nested",
            )

        async with self.client.transaction():
            if owns_root:
                statement_ms = _whole_ms(config.pass_statement_timeout)
                idle_ms = _whole_ms(config.pass_deadline + config.pass_statement_timeout)
                await self.client.execute(
                    sql.SQL(
                        """
                        SELECT set_config(
                            pass.name,
                            CASE
                                WHEN s.setting::bigint = 0 THEN pass.ms
                                ELSE least(s.setting::bigint, pass.ms)
                            END::text,
                            true
                        )
                        FROM (
                            VALUES
                                ('statement_timeout', %(statement)s::bigint),
                                ('lock_timeout', %(statement)s::bigint),
                                ('idle_in_transaction_session_timeout', %(idle)s::bigint)
                        ) AS pass (name, ms)
                        JOIN pg_settings AS s ON s.name = pass.name
                        """
                    ),
                    {"statement": statement_ms, "idle": idle_ms},
                )

            if in_order:
                await self.client.advisory_xact_lock(await self._route_lock_key())

            marked = _IN_ORDER_ROUTE.set(str(self.spec.name)) if in_order else None

            try:
                yield budget

            finally:
                if marked is not None:
                    _IN_ORDER_ROUTE.reset(marked)

    # ....................... #

    async def _route_lock_key(self) -> int:
        """The advisory-lock key in-order passes of this route take, equal in every process."""

        table = await self._table()
        tenant_id = self.require_tenant_if_aware()
        tenant = () if tenant_id is None else (tenant_id,)

        return advisory_lock_key(
            "forze.outbox.in_order", table.schema, table.name, str(self.spec.name), *tenant
        )

    # ....................... #

    async def _table(self) -> PostgresQualifiedName:
        tenant_id = self.require_tenant_if_aware()
        return await resolve_postgres_qname(self.config.relation, tenant_id)

    # ....................... #

    async def persist_rows(self, rows: Sequence[StagedOutboxEntry]) -> int:
        if not rows:
            return 0

        if len(rows) > self.config.max_flush_rows:
            raise exc.internal(
                f"Outbox flush exceeds max_flush_rows ({self.config.max_flush_rows})."
            )

        table = await self._table()
        hlc_ordering = self.config.hlc_ordering
        propagate_trace = self.config.propagate_trace
        cols = (
            "id",
            "outbox_route",
            "event_id",
            "event_type",
            "tenant_id",
            "execution_id",
            "correlation_id",
            "causation_id",
            "occurred_at",
            "payload",
            "status",
            "created_at",
            "attempts",
            "available_at",
            "ordering_key",
            *(("hlc",) if hlc_ordering else ()),
            *(("traceparent",) if propagate_trace else ()),
        )
        col_idents = [sql.Identifier(c) for c in cols]
        row_template = (
            sql.SQL("(")
            + sql.SQL(", ").join(
                sql.SQL("statement_timestamp()") if c == "created_at" else sql.Placeholder()
                for c in cols
            )
            + sql.SQL(")")
        )
        value_parts = [row_template] * len(rows)
        flat_params: list[Any] = []

        for entry in rows:
            event = entry.event
            flat_params.extend(
                [
                    uuid7(),
                    entry.outbox_route,
                    event.event_id,
                    event.event_type,
                    event.tenant_id,
                    event.execution_id,
                    event.correlation_id,
                    event.causation_id,
                    event.occurred_at,
                    Jsonb(entry.payload_json),
                    OutboxStatus.PENDING.value,
                    0,
                    None,
                    event.ordering_key,
                    *(
                        (event.hlc.pack() if event.hlc is not None else None,)
                        if hlc_ordering
                        else ()
                    ),
                    *((event.traceparent,) if propagate_trace else ()),
                ]
            )

        stmt = sql.SQL(
            """
            INSERT INTO {table} ({cols})
            VALUES {vals}
            ON CONFLICT (outbox_route, event_id) DO NOTHING
            """
        ).format(
            table=table.ident(),
            cols=sql.SQL(", ").join(col_idents),
            vals=sql.SQL(", ").join(value_parts),
        )

        rowcount = await self.client.execute(stmt, flat_params, return_rowcount=True)
        return int(rowcount or 0)

    # ....................... #

    async def claim_pending(
        self,
        *,
        limit: int | None = None,
    ) -> Sequence[OutboxClaim]:
        table = await self._table()
        max_n = limit if limit is not None else self.config.max_claim_rows
        route = str(self.spec.name)
        tenant_id = self.require_tenant_if_aware()

        tenant_filter = sql.SQL("")
        params: dict[str, Any] = {
            "route": route,
            "limit": max_n,
            "pending": OutboxStatus.PENDING.value,
            "processing": OutboxStatus.PROCESSING.value,
        }

        if tenant_id is not None:
            tenant_filter = sql.SQL("AND tenant_id = %(tenant_id)s")
            params["tenant_id"] = tenant_id

        # HLC ordering: claim in causal order, with the time-ordered uuid7 ``id``
        # as a deterministic tiebreaker; legacy null-hlc rows fall back to
        # ``created_at``. Off keeps the size-only created_at order, byte for byte.
        hlc_ordering = self.config.hlc_ordering
        propagate_trace = self.config.propagate_trace
        # An in-order claim breaks created_at ties by id, before the limit picks the batch
        # (one flush stamps every row alike), and takes waiting rows too, to stop at them.
        in_order = self.transactional_passes and _IN_ORDER_ROUTE.get() == route
        order_by = sql.SQL(
            "hlc NULLS LAST, created_at, id"
            if hlc_ordering
            else "created_at, id"
            if in_order
            else "created_at"
        )
        available = sql.SQL(
            ""
            if in_order
            else "AND (available_at IS NULL OR available_at <= statement_timestamp())"
        )
        hlc_returning = sql.SQL(", t.hlc") if hlc_ordering else sql.SQL("")
        trace_returning = sql.SQL(", t.traceparent") if propagate_trace else sql.SQL("")
        waiting_returning = (
            sql.SQL(", t.available_at > statement_timestamp() AS waiting")
            if in_order
            else sql.SQL("")
        )
        columns = sql.SQL(
            """
                t.id, t.outbox_route, t.event_id, t.event_type, t.payload,
                t.tenant_id, t.execution_id, t.correlation_id, t.causation_id,
                t.occurred_at, t.attempts, t.ordering_key, t.created_at{hlc_returning}{trace_returning}{waiting_returning}
            """
        ).format(
            hlc_returning=hlc_returning,
            trace_returning=trace_returning,
            waiting_returning=waiting_returning,
        )

        if self.transactional_passes:
            # The row lock is the claim: no new row version, no index entries. It lasts as
            # long as the pass's transaction, so outside one it would end with the statement
            # and leave nothing to stop a second relay taking the same rows.
            if not self.client.is_in_transaction():
                raise exc.precondition(
                    f"Outbox route {route!r} uses consume storage, so claim_pending must run "
                    "inside a transaction: enter the store's pass_scope() around the pass.",
                    code="outbox_claim_outside_transaction",
                )

            if self.config.delivery_log is not None:
                # Resolved here, before anything is published, and again at the mark: a log
                # resolver that fails only at the mark rolls back a batch already sent, and
                # sends it again on every pass.
                await resolve_postgres_qname(self.config.delivery_log, tenant_id)

            stmt = sql.SQL(
                """
                SELECT {columns}
                FROM {table} AS t
                WHERE outbox_route = %(route)s
                  AND status = %(pending)s
                  {available}
                  {tenant_filter}
                ORDER BY {order_by}
                LIMIT %(limit)s
                FOR UPDATE SKIP LOCKED
                """
            ).format(
                columns=columns,
                table=table.ident(),
                available=available,
                tenant_filter=tenant_filter,
                order_by=order_by,
            )

        else:
            stmt = sql.SQL(
                """
                WITH picked AS (
                    SELECT id
                    FROM {table}
                    WHERE outbox_route = %(route)s
                      AND status = %(pending)s
                      AND (available_at IS NULL OR available_at <= statement_timestamp())
                      {tenant_filter}
                    ORDER BY {order_by}
                    LIMIT %(limit)s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE {table} AS t
                SET status = %(processing)s,
                    processing_at = statement_timestamp()
                FROM picked
                WHERE t.id = picked.id
                RETURNING {columns}
                """
            ).format(
                table=table.ident(),
                tenant_filter=tenant_filter,
                order_by=order_by,
                columns=columns,
            )

        rows = await self.client.fetch_all(stmt, params)

        # ``UPDATE … RETURNING`` does not preserve the picked CTE's ``ORDER BY``
        # (Postgres decouples the two), so re-apply the claim order in Python.
        if hlc_ordering:
            rows = sorted(
                rows,
                key=lambda r: (
                    r.get("hlc") is None,  # NULLS LAST
                    r.get("hlc") or 0,
                    r["created_at"],
                    r["id"],
                ),
            )

        else:
            rows = sorted(rows, key=lambda r: (r["created_at"], r["id"]))

        if in_order:
            # A row still waiting out a backoff, which an ordinary relay of the route gave it,
            # holds back every row behind it.
            waiting = next((index for index, row in enumerate(rows) if row["waiting"]), len(rows))
            rows = rows[:waiting]

        return [
            OutboxClaim(
                id=row["id"],
                outbox_route=row["outbox_route"],
                event_id=row["event_id"],
                event_type=row["event_type"],
                payload=dict(row["payload"]),
                tenant_id=row.get("tenant_id"),
                execution_id=row.get("execution_id"),
                correlation_id=row.get("correlation_id"),
                causation_id=row.get("causation_id"),
                occurred_at=row.get("occurred_at"),
                attempts=int(row.get("attempts") or 0),
                ordering_key=row.get("ordering_key"),
                hlc=(
                    HlcTimestamp.unpack(row["hlc"])
                    if hlc_ordering and row.get("hlc") is not None
                    else None
                ),
                traceparent=row.get("traceparent") if propagate_trace else None,
            )
            for row in rows
        ]

    async def mark_published(self, ids: Sequence[UUID]) -> int:
        if not self.transactional_passes:
            return await self._mark(ids, OutboxStatus.PUBLISHED)

        if not ids:
            return 0

        # A claimed row is still ``pending`` under consume; the pass's row lock is what
        # makes it this relay's.
        table = await self._table()
        delete = sql.SQL(
            """
            DELETE FROM {table}
            WHERE id = ANY(%(ids)b::uuid[])
              AND status = %(pending)s
            """
        ).format(table=table.ident())
        params: dict[str, Any] = {"ids": _as_uuids(ids), "pending": OutboxStatus.PENDING.value}

        if self.config.delivery_log is not None:
            # One statement, so a log row exists exactly when its delete commits, and a log
            # that cannot be written fails the delete, and with it the pass.
            log = await resolve_postgres_qname(
                self.config.delivery_log, self.require_tenant_if_aware()
            )
            delete = sql.SQL(
                """
                WITH consumed AS (
                    {delete}
                    RETURNING id, outbox_route, event_id, tenant_id
                )
                INSERT INTO {log} (id, outbox_route, event_id, tenant_id, published_at)
                SELECT id, outbox_route, event_id, tenant_id, statement_timestamp()
                FROM consumed
                """
            ).format(delete=delete, log=log.ident())

        return int(await self.client.execute(delete, params, return_rowcount=True) or 0)

    async def mark_failed(
        self,
        ids: Sequence[UUID],
        *,
        error: str | None = None,
    ) -> int:
        if not self.transactional_passes:
            return await self._mark(ids, OutboxStatus.FAILED, error=error)

        return await self._update_claimed(
            ids,
            sql.SQL("status = %(failed)s, last_error = %(last_error)s"),
            {"failed": OutboxStatus.FAILED.value, "last_error": error},
        )

    async def _update_claimed(
        self,
        ids: Sequence[UUID],
        assignments: sql.Composable,
        params: dict[str, Any],
    ) -> int:
        """Update rows a consume pass claimed: they are still ``pending``, under its lock."""

        if not ids:
            return 0

        table = await self._table()
        stmt = sql.SQL(
            """
            UPDATE {table}
            SET {assignments}
            WHERE id = ANY(%(ids)b::uuid[])
              AND status = %(pending)s
            """
        ).format(table=table.ident(), assignments=assignments)
        params = {**params, "ids": _as_uuids(ids), "pending": OutboxStatus.PENDING.value}

        return int(await self.client.execute(stmt, params, return_rowcount=True) or 0)

    async def _mark(
        self,
        ids: Sequence[UUID],
        status: OutboxStatus,
        *,
        error: str | None = None,
    ) -> int:
        if not ids:
            return 0

        table = await self._table()
        params: dict[str, Any] = {
            "ids": _as_uuids(ids),
            "status": status.value,
            "processing": OutboxStatus.PROCESSING.value,
            "last_error": error,
        }
        published = sql.SQL(
            "published_at = statement_timestamp()," if status == OutboxStatus.PUBLISHED else ""
        )

        stmt = sql.SQL(
            """
            UPDATE {table}
            SET status = %(status)s,
                {published}
                last_error = %(last_error)s
            WHERE id = ANY(%(ids)b::uuid[])
              AND status = %(processing)s
            """
        ).format(table=table.ident(), published=published)

        rowcount = await self.client.execute(stmt, params, return_rowcount=True)
        return int(rowcount or 0)

    async def mark_retry(
        self,
        ids: Sequence[UUID],
        *,
        attempts: int,
        available_at: datetime | None = None,
        available_in: timedelta | None = None,
        error: str | None = None,
    ) -> int:
        check_retry_due(available_at=available_at, available_in=available_in)
        due = {
            "available_at": available_at,
            "available_in": None if available_in is None else available_in.total_seconds(),
        }

        if self.transactional_passes:
            return await self._update_claimed(
                ids,
                sql.SQL(
                    "attempts = %(attempts)s, available_at = {due}, last_error = %(last_error)s"
                ).format(due=_RETRY_DUE),
                {"attempts": attempts, **due, "last_error": error},
            )

        if not ids:
            return 0

        table = await self._table()
        params: dict[str, Any] = {
            "ids": _as_uuids(ids),
            "pending": OutboxStatus.PENDING.value,
            "processing": OutboxStatus.PROCESSING.value,
            "attempts": attempts,
            **due,
            "last_error": error,
        }

        stmt = sql.SQL(
            """
            UPDATE {table}
            SET status = %(pending)s,
                processing_at = NULL,
                attempts = %(attempts)s,
                available_at = {due},
                last_error = %(last_error)s
            WHERE id = ANY(%(ids)b::uuid[])
              AND status = %(processing)s
            """
        ).format(table=table.ident(), due=_RETRY_DUE)

        rowcount = await self.client.execute(stmt, params, return_rowcount=True)
        return int(rowcount or 0)

    async def reclaim_stale_processing(
        self,
        *,
        older_than: datetime | None = None,
        stale_after: timedelta | None = None,
    ) -> int:
        bound = reclaim_bound(older_than=older_than, stale_after=stale_after)
        table = await self._table()
        route = str(self.spec.name)
        tenant_id = self.require_tenant_if_aware()

        tenant_filter = sql.SQL("")
        # A window goes in as seconds, so a day is 24 hours whatever the session's time zone.
        cutoff = sql.SQL(
            "%(bound)s"
            if isinstance(bound, datetime)
            else "statement_timestamp() - make_interval(secs => %(bound)s)"
        )
        params: dict[str, Any] = {
            "route": route,
            "bound": bound if isinstance(bound, datetime) else bound.total_seconds(),
            "pending": OutboxStatus.PENDING.value,
            "processing": OutboxStatus.PROCESSING.value,
        }

        if tenant_id is not None:
            tenant_filter = sql.SQL("AND tenant_id = %(tenant_id)s")
            params["tenant_id"] = tenant_id

        stmt = sql.SQL(
            """
            UPDATE {table}
            SET status = %(pending)s,
                processing_at = NULL
            WHERE outbox_route = %(route)s
              AND status = %(processing)s
              AND processing_at IS NOT NULL
              AND processing_at < {cutoff}
              {tenant_filter}
            """
        ).format(table=table.ident(), cutoff=cutoff, tenant_filter=tenant_filter)

        rowcount = await self.client.execute(stmt, params, return_rowcount=True)
        return int(rowcount or 0)

    async def requeue_failed(self, ids: Sequence[UUID]) -> int:
        if not ids:
            return 0

        table = await self._table()
        params: dict[str, Any] = {
            "ids": _as_uuids(ids),
            "pending": OutboxStatus.PENDING.value,
            "failed": OutboxStatus.FAILED.value,
        }
        # Consume storage never writes the two timestamps, so it leaves them alone and a
        # table that has dropped them can still re-drive its parked rows.
        retain_only = (
            sql.SQL("")
            if self.transactional_passes
            else sql.SQL("processing_at = NULL, published_at = NULL,")
        )

        stmt = sql.SQL(
            """
            UPDATE {table}
            SET status = %(pending)s,
                {retain_only}
                last_error = NULL,
                attempts = 0,
                available_at = NULL
            WHERE id = ANY(%(ids)b::uuid[])
              AND status = %(failed)s
            """
        ).format(table=table.ident(), retain_only=retain_only)

        rowcount = await self.client.execute(stmt, params, return_rowcount=True)
        return int(rowcount or 0)

    # ....................... #
    # Admin (observability) port

    def _admin_scope(self) -> tuple[sql.SQL, dict[str, Any]]:
        """Route + tenant predicate shared by every admin probe."""

        params: dict[str, Any] = {
            "route": str(self.spec.name),
            "pending": OutboxStatus.PENDING.value,
            "processing": OutboxStatus.PROCESSING.value,
            "failed": OutboxStatus.FAILED.value,
        }
        tenant_id = self.require_tenant_if_aware()
        tenant_filter = sql.SQL("")

        if tenant_id is not None:
            tenant_filter = sql.SQL("AND tenant_id = %(tenant_id)s")
            params["tenant_id"] = tenant_id

        return tenant_filter, params

    # ....................... #

    async def has_undrained(self) -> bool:
        table = await self._table()
        tenant_filter, params = self._admin_scope()

        # EXISTS, not count(*): one index seek and stop at the first hit, so a quiesce loop
        # can poll this without paying for the table's published history. Statuses are an
        # IN-list rather than `status <> 'published'` — an inequality cannot seek a btree,
        # so the negated form would scan every row ever emitted.
        stmt = sql.SQL(
            """
            SELECT EXISTS (
                SELECT 1
                FROM {table}
                WHERE outbox_route = %(route)s
                  AND status IN (%(pending)s, %(processing)s)
                  {tenant_filter}
            )
            """
        ).format(table=table.ident(), tenant_filter=tenant_filter)

        return bool(await self.client.fetch_value(stmt, params, default=False))

    # ....................... #

    async def depth(self) -> OutboxDepth:
        table = await self._table()
        tenant_filter, params = self._admin_scope()

        # Undrained buckets only. `published` is excluded deliberately: nothing prunes it, so
        # it grows with every event ever emitted and counting it would scan the whole table.
        stmt = sql.SQL(
            """
            SELECT status, count(*) AS n
            FROM {table}
            WHERE outbox_route = %(route)s
              AND status IN (%(pending)s, %(processing)s, %(failed)s)
              {tenant_filter}
            GROUP BY status
            """
        ).format(table=table.ident(), tenant_filter=tenant_filter)

        rows = await self.client.fetch_all(stmt, params)
        counts = {str(row["status"]): int(row["n"]) for row in rows}

        return OutboxDepth(
            pending=counts.get(OutboxStatus.PENDING.value, 0),
            processing=counts.get(OutboxStatus.PROCESSING.value, 0),
            failed=counts.get(OutboxStatus.FAILED.value, 0),
        )

    # ....................... #

    async def oldest_pending_age(self) -> timedelta | None:
        table = await self._table()
        tenant_filter, params = self._admin_scope()

        # Keyed on created_at, which every route has — `hlc` exists only under
        # `hlc_ordering`, so ordering by it would make this probe config-dependent.
        stmt = sql.SQL(
            """
            SELECT statement_timestamp() - min(created_at) AS age
            FROM {table}
            WHERE outbox_route = %(route)s
              AND status = %(pending)s
              {tenant_filter}
            """
        ).format(table=table.ident(), tenant_filter=tenant_filter)

        return await self.client.fetch_value(stmt, params)
