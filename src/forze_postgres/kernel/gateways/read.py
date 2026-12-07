"""Read-only gateway for fetching documents from a Postgres relation."""

from forze_postgres._compat import require_psycopg

require_psycopg()

# ....................... #

import json
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import (
    Any,
    Literal,
    Never,
    TypeVar,
    cast,
    final,
    overload,
)
from uuid import UUID

import attrs
from psycopg import sql
from pydantic import BaseModel

from forze.application.contracts.document import RowLockMode
from forze.application.contracts.querying import (
    AggregatesExpression,
    CursorPaginationExpression,
    QueryExpr,
    QueryFilterExpression,
    QuerySortExpression,
    normalize_sorts_for_keyset,
    resolved_cursor_limit,
    validate_cursor_token,
)
from forze.application.integrations.crypto.census import decode_cursor_page
from forze.application.integrations.persistence import (
    ReadValidationCodecMixin,
    document_cursor_binding,
)
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict, build_projection
from forze.domain.constants import ID_FIELD
from forze_postgres.kernel._logger import logger
from forze_postgres.kernel.client import undo_local_settings_on_exit
from forze_postgres.kernel.relation import RelationSpec, resolve_postgres_qname
from forze_postgres.kernel.sql import (
    build_order_by_sql,
    build_seek_condition,
)
from forze_postgres.kernel.sql.query import (
    AggregateStatement,
    PsycopgQueryRenderer,
    compose_aggregate_statement,
)
from forze_postgres.kernel.sql.query.nested import sort_key_expr, sort_key_not_null

from .base import ID_ARRAY, PostgresGateway

# ----------------------- #


def _for_update_sql(mode: RowLockMode) -> sql.SQL | None:
    if mode is False:
        return None

    if mode is True:
        return sql.SQL(" FOR UPDATE")

    if mode == "nowait":
        return sql.SQL(" FOR UPDATE NOWAIT")

    if mode == "skip_locked":
        return sql.SQL(" FOR UPDATE SKIP LOCKED")

    raise exc.internal(f"Invalid for_update mode: {mode!r}")


# ----------------------- #


def _param_text(value: Any) -> str:
    """Serialize a bound query-parameter value to GUC text.

    Strings pass through bare so typed casts like ``::date``/``::int`` see the raw value (not a
    quoted JSON string). Every other value — containers, bools, numbers, already JSON-normalized by
    ``model_dump(mode="json")`` — is JSON-encoded, so a view reads it with ``current_setting(...)``
    cast to ``::jsonb`` (or ``::boolean`` for ``true``/``false``) without Python ``repr`` artifacts.
    """

    if isinstance(value, str):
        return value

    return json.dumps(value)


# ----------------------- #

T = TypeVar("T", bound=BaseModel)
M = TypeVar("M", bound=BaseModel)

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresReadGateway[M: BaseModel](
    ReadValidationCodecMixin[M],
    PostgresGateway[M],
):
    """Read-only gateway providing single/batch lookups, filtered queries, and counting."""

    read_validation: Literal["strict", "trusted"] = attrs.field(
        default="strict",
        kw_only=True,
    )

    param_namespace: str = attrs.field(default="forze", kw_only=True)
    """Namespace prefix for query-parameter session settings (``<namespace>.<field>``)."""

    params_required: bool = attrs.field(default=False, kw_only=True)
    """Whether the spec declares a query-parameter contract (binding is then mandatory)."""

    bound_params: BaseModel | None = attrs.field(default=None, kw_only=True)
    """Query parameters bound via ``with_parameters``; applied as session settings per read."""

    lock_relation: RelationSpec | None = attrs.field(default=None, kw_only=True)
    """Write relation a locking read takes its row lock on, set when it differs from
    :attr:`relation`. A view that joins references with ``LEFT JOIN`` refuses ``FOR UPDATE``."""

    # ....................... #

    def _require_params_bound(self) -> None:
        """Fail closed when the relation needs query parameters but none were bound."""

        if self.params_required and self.bound_params is None:
            raise exc.precondition(
                "This read requires query parameters; acquire the port via with_parameters(...) "
                "before reading.",
                code="query_parameters_unbound",
            )

    # ....................... #

    async def _apply_params(self) -> list[str]:
        """Apply bound query parameters as transaction-local session settings.

        Emits ``set_config('<namespace>.<field>', <value>, true)`` for each field — equivalent to
        ``SET LOCAL`` but with the (custom, dotted) setting name and value passed as safe arguments
        rather than composed into identifier/literal SQL. Must run inside a transaction so the
        settings are local to the surrounding read.

        ``None`` values are skipped rather than serialized to an empty string: a GUC the view reads
        with ``current_setting('<namespace>.<field>', true)`` then yields SQL ``NULL`` (castable to
        any type) instead of ``''`` (which fails a typed cast like ``::date``). A view reading an
        optional parameter must use the ``missing_ok`` form ``current_setting(name, true)``.

        Strings pass through bare (for ``::date``/``::int`` casts); every other value is
        JSON-encoded so a view can read containers/bools with ``current_setting(...)::jsonb`` —
        see :func:`_param_text`.

        Returns the fields it set so :meth:`_reset_params` clears exactly those — never re-reading
        ``bound_params``, which may have been re-bound on a reused gateway between apply and reset.
        """

        if self.bound_params is None:
            return []

        data = self.bound_params.model_dump(mode="json")

        applied = [field for field, value in data.items() if value is not None]

        if not applied:
            return []

        calls = [
            sql.SQL("set_config({name}, {val}, true)").format(
                name=sql.Literal(f"{self.param_namespace}.{field}"),
                val=sql.Literal(_param_text(data[field])),
            )
            for field in applied
        ]

        await self.client.execute(sql.SQL("SELECT {}").format(sql.SQL(", ").join(calls)))

        return applied

    # ....................... #

    async def _reset_params(self, fields: list[str]) -> None:
        """Clear the transaction-local param GUCs so they don't outlive this read.

        ``set_config(..., true)`` is transaction-scoped, not savepoint-scoped: when the
        read runs inside a caller transaction, :meth:`_read_one` etc. open a *savepoint*,
        and on its RELEASE the settings merge into the outer transaction — leaking a read's
        parameters into later statements. Resetting each param GUC to its default (``NULL``)
        after the fetch, still inside the savepoint, keeps every read's parameters confined
        to itself.

        *fields* is the exact set :meth:`_apply_params` returned for this read — resetting those
        rather than re-deriving them from ``bound_params`` keeps a read that re-binds the gateway
        mid-flight (apply, then a concurrent re-bind, then reset) from leaving a GUC it set unset
        while clearing one it never touched.
        """

        if not fields:
            return

        calls = [
            sql.SQL("set_config({name}, NULL, true)").format(
                name=sql.Literal(f"{self.param_namespace}.{field}"),
            )
            for field in fields
        ]

        await self.client.execute(sql.SQL("SELECT {}").format(sql.SQL(", ").join(calls)))

    # ....................... #

    @asynccontextmanager
    async def _bound_params_scope(self) -> AsyncGenerator[None]:
        """A transaction with the bound params applied for the body and reset afterwards.

        The reset runs through :func:`undo_local_settings_on_exit`, so a fetch that fails
        (and typically aborts the transaction, making the reset fail too) surfaces its own
        error — the reset failure is logged, never raised in its place.
        """

        async with self.client.transaction():
            applied = await self._apply_params()

            async with undo_local_settings_on_exit(lambda: self._reset_params(applied)):
                yield

    # ....................... #

    async def _read_one(
        self,
        stmt: Any,
        params: Any,
        *,
        row_factory: Literal["dict"] = "dict",
    ) -> JsonDict | None:
        self._require_params_bound()

        async with self._rls():
            if self.bound_params is None:
                return await self.client.fetch_one(stmt, params, row_factory=row_factory)

            async with self._bound_params_scope():
                return await self.client.fetch_one(stmt, params, row_factory=row_factory)

    async def _read_all(
        self,
        stmt: Any,
        params: Any,
        *,
        row_factory: Literal["dict"] = "dict",
    ) -> list[JsonDict]:
        self._require_params_bound()

        async with self._rls():
            if self.bound_params is None:
                return await self.client.fetch_all(stmt, params, row_factory=row_factory)

            async with self._bound_params_scope():
                return await self.client.fetch_all(stmt, params, row_factory=row_factory)

    async def _read_value(self, stmt: Any, params: Any, *, default: Any = None) -> Any:
        self._require_params_bound()

        async with self._rls():
            if self.bound_params is None:
                return await self.client.fetch_value(stmt, params, default=default)

            async with self._bound_params_scope():
                return await self.client.fetch_value(stmt, params, default=default)

    async def _read_batched(
        self,
        stmt: Any,
        params: Any,
        *,
        batch_size: int,
        row_factory: Literal["dict"] = "dict",
    ) -> AsyncGenerator[list[JsonDict] | list[tuple[Any, ...]]]:
        self._require_params_bound()
        # Passed to the client rather than scoped here: a consumer that stops early would close
        # a scope opened in this generator from another context.
        values = await self._rls_values()
        # Checked again inside the scan's scope, on the client the scan runs on (see _rls).
        before = self._qname if values is not None else None

        if self.bound_params is None:
            async for batch in self.client.fetch_all_batched(
                stmt,
                params,
                batch_size=batch_size,
                row_factory=row_factory,
                local_settings=values,
                before=before,
            ):
                yield batch
            return

        async with self._bound_params_scope():
            async for batch in self.client.fetch_all_batched(
                stmt,
                params,
                batch_size=batch_size,
                row_factory=row_factory,
                local_settings=values,
                before=before,
            ):
                yield batch

    # ....................... #

    def _effective_sql_limit(self, limit: int | None) -> int | None:
        """Apply :attr:`~forze_postgres.kernel.gateways.base.PostgresGateway.find_many_implicit_limit` when *limit* is omitted."""

        if limit is not None:
            return limit

        return self.find_many_implicit_limit

    # ....................... #

    def _cap_probe_limit(self, limit: int | None) -> tuple[int | None, int | None]:
        """Return ``(sql_limit, implicit_cap)`` for a ``find_many``-style read.

        When the caller omits *limit* and an implicit cap applies, the SQL ``LIMIT`` becomes
        ``cap + 1`` — one probe row past the cap — so :meth:`_truncate_at_cap` can tell whether
        results were actually truncated (and warn) rather than silently returning ``cap`` rows
        with no signal. Otherwise the caller's *limit* is used and no cap applies.
        """

        if limit is not None:
            return limit, None

        cap = self.find_many_implicit_limit

        if cap is None:
            return None, None

        return cap + 1, cap

    # ....................... #

    def _truncate_at_cap(self, rows: list[JsonDict], implicit_cap: int | None) -> list[JsonDict]:
        """Drop the probe row and warn when an implicit-cap read found more rows than the cap.

        A ``find_many`` without an explicit limit that hits the default cap silently loses
        rows; this surfaces it in logs so the footgun is visible, and returns exactly the
        first ``implicit_cap`` rows.
        """

        if implicit_cap is None or len(rows) <= implicit_cap:
            return rows

        logger.warning(
            "find_many hit the implicit row cap and more rows exist; pass an explicit "
            "limit or paginate to read them all.",
            relation=self.model_type.__name__,
            implicit_cap=implicit_cap,
        )

        return rows[:implicit_cap]

    # ....................... #

    async def get(
        self,
        pk: UUID,
        *,
        for_update: RowLockMode = False,
    ) -> M:
        where_sql = sql.SQL("{pk} = {ph}").format(
            pk=self.ident_pk(),
            ph=sql.Placeholder(),
        )
        where_params = [pk]

        where_sql, where_params = self._add_tenant_where(where_sql, where_params)  # type: ignore[assignment]

        row = await self._select_one(self.return_clause(), where_sql, where_params, for_update)

        if row is None:
            raise exc.not_found(f"Record not found: {pk}")

        return await self._adecode_row(row)

    # ....................... #

    async def _select_one(
        self,
        cols: sql.Composable,
        where: sql.Composable,
        params: list[Any],
        for_update: RowLockMode,
    ) -> JsonDict | None:
        """Read the first row matching *where*, row-locked when *for_update* asks for it.

        With a :attr:`lock_relation`, the lock statement picks the matching ids here and locks
        their rows there (tenant-scoped like the read), and the row is read only after its lock
        is held, so it comes back as locked rather than as an earlier snapshot saw it. A row that
        no longer matches once locked (it changed while the lock was awaited) is skipped, as
        Postgres skips a row that fails its recheck, and the next match is tried.

        :param cols: Select list.
        :param where: Predicate over :attr:`relation`, tenant condition included.
        :param params: Parameters of *where*.
        :param for_update: Row lock mode.
        :returns: The row, or ``None`` when nothing matches (or every match is locked, with
            ``skip_locked``).
        """

        fu = _for_update_sql(for_update)
        table = (await self._qname()).ident()
        stmt = sql.SQL("SELECT {cols} FROM {table} WHERE {where} LIMIT 1").format(
            cols=cols,
            table=table,
            where=where,
        )

        if fu is None:
            return await self._read_one(stmt, params)

        self.client.require_transaction()

        if self.lock_relation is None:
            return await self._read_one(stmt + fu, params)

        lock_table = await resolve_postgres_qname(
            self.lock_relation,
            self._tenant_id_for_resolve(),
        )
        lock_pk = sql.Identifier("t", ID_FIELD)
        not_skipped, tenant_params = self._add_tenant_where(
            sql.SQL("NOT ({pk} = ANY({ph}))").format(pk=lock_pk, ph=sql.Placeholder()),
            [],
            table_alias="t",
        )
        # Plain FOR UPDATE locks only ``t``: the read relation sits in a sublink, not in FROM.
        lock_stmt = (
            sql.SQL(
                "SELECT {lock_pk} FROM {lock} AS t "
                "WHERE {lock_pk} IN (SELECT {pk} FROM {table} WHERE ({where})) AND {not_skipped} "
                "LIMIT 1"
            ).format(
                lock_pk=lock_pk,
                lock=lock_table.ident(),
                pk=self.ident_pk(),
                table=table,
                where=where,
                not_skipped=not_skipped,
            )
            + fu
        )
        read_stmt = sql.SQL(
            "SELECT {cols} FROM {table} WHERE ({where}) AND {pk} = {ph} LIMIT 1"
        ).format(
            cols=cols,
            table=table,
            where=where,
            pk=self.ident_pk(),
            ph=sql.Placeholder(),
        )
        skipped: list[UUID] = []

        # Each miss excludes one more id, so the loop ends within the number of matching rows.
        # A miss needs read committed: under repeatable read or serializable the lock statement
        # fails with a serialization error on a row changed after the snapshot, which the
        # re-read shares.
        while (
            pk := await self._read_value(lock_stmt, [*params, skipped, *tenant_params])
        ) is not None:
            row = await self._read_one(read_stmt, [*params, pk])

            if row is not None:
                return row

            skipped.append(pk)

        return None

    # ....................... #

    async def get_many(self, pks: Sequence[UUID]) -> list[M]:
        self._require_params_bound()

        if not pks:
            return []

        where_sql = sql.SQL("{pk} = ANY({ph})").format(
            pk=self.ident_pk(),
            ph=ID_ARRAY,
        )
        where_params = [list(pks)]

        where_sql, where_params = self._add_tenant_where(where_sql, where_params)  # type: ignore[assignment]

        stmt = sql.SQL("SELECT {cols} FROM {table} WHERE {where}").format(
            cols=self.return_clause(),
            table=(await self._qname()).ident(),
            where=where_sql,
        )

        rows = await self._read_all(stmt, where_params, row_factory="dict")

        m = {row[ID_FIELD]: row for row in rows}
        ordered = [m[pk] for pk in pks if pk in m]
        missing = [x for x in pks if x not in m]

        if missing:
            raise exc.not_found(f"Some records not found: {missing}")

        return await self._adecode_rows(ordered)

    # ....................... #

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: None = ...,
        return_fields: None = ...,
    ) -> M | None: ...

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: type[T],
        return_fields: None = ...,
    ) -> T | None: ...

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: None = ...,
        return_fields: Sequence[str],
    ) -> JsonDict | None: ...

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: type[T],
        return_fields: Sequence[str],
    ) -> Never: ...

    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = False,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> M | T | JsonDict | None:
        # tenant id supplied by where clause
        where, params = await self.where_clause(filters)

        row = await self._select_one(
            self.return_clause(return_model, return_fields),
            where,
            params,
            for_update,
        )

        if row is None:
            return None

        if return_model is not None:
            return await self._adecode_row(row, model=return_model)

        if return_fields is not None:
            [decrypted] = await self._adecrypt_projection_rows((row,))
            return build_projection(decrypted, return_fields)

        return await self._adecode_row(row)

    # ....................... #

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: AggregatesExpression,
        return_model: None = ...,
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[JsonDict]: ...

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: AggregatesExpression,
        return_model: type[T],
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[T]: ...

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: None = ...,
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[M]: ...

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: type[T],
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[T]: ...

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: None = ...,
        return_fields: Sequence[str],
        parsed: QueryExpr | None = ...,
    ) -> list[JsonDict]: ...

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: type[T],
        return_fields: Sequence[str],
        parsed: QueryExpr | None = ...,
    ) -> Never: ...

    async def find_many(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        limit: int | None = None,
        offset: int | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        aggregates: AggregatesExpression | None = None,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
        parsed: QueryExpr | None = None,
    ) -> list[M] | list[T] | list[JsonDict]:
        if aggregates is not None:
            return await self.find_many_aggregates(
                filters=filters,
                limit=limit,
                offset=offset,
                sorts=sorts,
                aggregates=aggregates,
                return_model=return_model,
                return_fields=return_fields,
                parsed=parsed,
            )

        # tenant id supplied by where clause
        where, params = await self.where_clause(filters, parsed=parsed)
        sort_clause = await self.order_by_clause(sorts)

        stmt = sql.SQL("SELECT {cols} FROM {table} WHERE {where}").format(
            cols=self.return_clause(return_model, return_fields),
            table=(await self._qname()).ident(),
            where=where,
        )

        if sort_clause is not None:
            stmt += sql.SQL(" ORDER BY {sort}").format(sort=sort_clause)

        sql_limit, implicit_cap = self._cap_probe_limit(limit)

        if sql_limit is not None:
            stmt += sql.SQL(" LIMIT {}").format(sql.Placeholder())
            params.append(sql_limit)

        if offset is not None:
            stmt += sql.SQL(" OFFSET {}").format(sql.Placeholder())
            params.append(offset)

        rows = self._truncate_at_cap(
            await self._read_all(stmt, params, row_factory="dict"), implicit_cap
        )

        if return_model is not None:
            return await self._adecode_rows(rows, model=return_model)

        if return_fields is not None:
            decrypted = await self._adecrypt_projection_rows(rows)
            return [build_projection(row, return_fields) for row in decrypted]

        return await self._adecode_rows(rows)

    # ....................... #

    async def find_many_chunked(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        limit: int | None = None,
        offset: int | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        fetch_batch_size: int = 2000,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> AsyncGenerator[list[M] | list[T] | list[JsonDict]]:
        """Like :meth:`find_many` but yield validated row batches from the driver.

        Each yielded list has at most ``fetch_batch_size`` rows (except possibly
        the last). Requires the same ``return_model`` / ``return_fields`` rules
        as :meth:`find_many`; aggregates are not supported.
        """

        if return_model is not None and return_fields is not None:
            raise exc.internal("return_model and return_fields cannot be combined")

        where, params = await self.where_clause(filters)
        sort_clause = await self.order_by_clause(sorts)

        stmt = sql.SQL("SELECT {cols} FROM {table} WHERE {where}").format(
            cols=self.return_clause(return_model, return_fields),
            table=(await self._qname()).ident(),
            where=where,
        )

        if sort_clause is not None:
            stmt += sql.SQL(" ORDER BY {sort}").format(sort=sort_clause)

        eff_limit = self._effective_sql_limit(limit)

        if eff_limit is not None:
            stmt += sql.SQL(" LIMIT {}").format(sql.Placeholder())
            params.append(eff_limit)

        if offset is not None:
            stmt += sql.SQL(" OFFSET {}").format(sql.Placeholder())
            params.append(offset)

        async for raw_chunk in self._read_batched(
            stmt,
            params,
            row_factory="dict",
            batch_size=fetch_batch_size,
        ):
            dict_chunk: list[JsonDict] = cast(list[JsonDict], raw_chunk)
            if not dict_chunk:
                continue

            if return_fields is not None:
                decrypted = await self._adecrypt_projection_rows(dict_chunk)
                yield [build_projection(row, return_fields) for row in decrypted]

            elif return_model is not None:
                await self._prepare_decode(dict_chunk)
                yield self._decode_rows(dict_chunk, model=return_model)

            else:
                await self._prepare_decode(dict_chunk)
                yield self._decode_rows(dict_chunk)

    # ....................... #

    async def find_many_aggregates(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        limit: int | None = None,
        offset: int | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        aggregates: AggregatesExpression,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
        parsed: QueryExpr | None = None,
    ) -> list[T] | list[JsonDict]:
        """Find aggregate rows."""

        if return_fields is not None:
            raise exc.internal("Aggregates cannot be combined with return_fields")

        aggregate = await self._aggregate_statement(filters, aggregates=aggregates, parsed=parsed)
        stmt = aggregate.stmt
        params = list(aggregate.params)
        sort_clause = PsycopgQueryRenderer.render_aggregate_order_by(aggregate.parsed, sorts)

        if sort_clause is not None:
            stmt += sql.SQL(" ORDER BY {sort}").format(sort=sort_clause)

        sql_limit, implicit_cap = self._cap_probe_limit(limit)

        if sql_limit is not None:
            stmt += sql.SQL(" LIMIT {}").format(sql.Placeholder())
            params.append(sql_limit)

        if offset is not None:
            stmt += sql.SQL(" OFFSET {}").format(sql.Placeholder())
            params.append(offset)

        rows = self._truncate_at_cap(
            await self._read_all(stmt, params, row_factory="dict"), implicit_cap
        )

        if return_model is not None:
            return await self._adecode_rows(rows, model=return_model)

        return list(rows)

    # ....................... #

    async def count_aggregates(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        *,
        aggregates: AggregatesExpression,
        parsed: QueryExpr | None = None,
    ) -> int:
        """Count aggregate result groups, after ``$having``."""

        aggregate = await self._aggregate_statement(filters, aggregates=aggregates, parsed=parsed)
        stmt = sql.SQL("SELECT COUNT(*) FROM ({inner}) AS agg").format(inner=aggregate.stmt)
        res = await self._read_value(stmt, list(aggregate.params), default=0)

        return int(res)

    # ....................... #

    async def _aggregate_statement(
        self,
        filters: QueryFilterExpression | None,  # type: ignore[valid-type]
        *,
        aggregates: AggregatesExpression,
        parsed: QueryExpr | None,
    ) -> AggregateStatement:
        """The grouped ``SELECT`` over this relation's rows *filters* match."""

        where, params = await self.where_clause(filters, parsed=parsed)
        renderer = PsycopgQueryRenderer(
            types=await self.column_types(),
            model_type=self.model_type,
            nested_field_hints=self.nested_field_hints,
        )

        return compose_aggregate_statement(
            renderer,
            aggregates,
            filter_parser=self.filter_parser,
            source=sql.SQL("FROM {table} WHERE {where}").format(
                table=(await self._qname()).ident(),
                where=where,
            ),
            source_params=list(params),
        )

    # ....................... #

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: None = ...,
        return_fields: None = ...,
    ) -> list[M]: ...

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: type[T],
        return_fields: None = ...,
    ) -> list[T]: ...

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: None = ...,
        return_fields: Sequence[str],
    ) -> list[JsonDict]: ...

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: type[T],
        return_fields: Sequence[str],
    ) -> Never: ...

    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> list[M] | list[T] | list[JsonDict]:
        raw_rows, _ = await self._cursor_rows(
            filters, cursor, sorts, return_model=return_model, return_fields=return_fields
        )

        # At most *lim* + 1 rows; caller slices and derives ``has_more``.
        async def decode(page: Sequence[JsonDict]) -> list[Any]:
            if return_model is not None:
                return await self._adecode_rows(page, model=return_model)

            if return_fields is not None:
                decrypted = await self._adecrypt_projection_rows(page)
                return [build_projection(r, return_fields) for r in decrypted]

            return await self._adecode_rows(page)

        return await decode_cursor_page(raw_rows, cursor, decode)

    # ....................... #

    async def find_many_with_cursor_seek(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        return_model: type[BaseModel] | None = None,
    ) -> tuple[list[Any], list[JsonDict]]:
        """A cursor page decoded into models, with each row's stored sort-key values.

        Both come from the one statement that read the page. A model holds what its validators
        made of the row (a lowercased email, say) while the store orders by what it holds, so a
        token must seek from the stored values; read back in a second statement, they could
        already have changed, and the next page would start in the wrong place.

        :returns: The decoded rows and, aligned with them, each row's sort-key root values.
        """

        raw_rows, seek_values = await self._cursor_rows(
            filters, cursor, sorts, return_model=return_model, with_seek_values=True
        )

        async def decode(page: Sequence[JsonDict]) -> list[Any]:
            return await self._adecode_rows(page, model=return_model)

        return await decode_cursor_page(raw_rows, cursor, decode), seek_values

    # ....................... #

    async def _cursor_rows(
        self,
        filters: QueryFilterExpression | None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None,
        sorts: QuerySortExpression | None,
        *,
        return_model: type[BaseModel] | None = None,
        return_fields: Sequence[str] | None = None,
        with_seek_values: bool = False,
    ) -> tuple[list[JsonDict], list[JsonDict]]:
        c = dict(cursor or {})

        if c.get("after") and c.get("before"):
            raise exc.validation("Cursor pagination: pass at most one of 'after' or 'before'")

        # Coerced + clamped to [1, MAX_CURSOR_LIMIT] so a non-int is a 400 (not a 500) and a
        # huge value can't materialize an unbounded ``LIMIT``.
        lim = resolved_cursor_limit(c)

        use_before = c.get("before") is not None
        use_after = c.get("after") is not None

        normalized = normalize_sorts_for_keyset(
            sorts,
            read_fields=self.read_fields,
            model=self.model_type,
            sealed=self.sealed_fields,
        )
        sort_keys = [k for k, _, _ in normalized]
        directions = [d for _, d, _ in normalized]
        nulls = [n for _, _, n in normalized]

        where_base, params = await self.where_clause(filters)
        types = await self.column_types()
        alias = self.filter_table_alias
        exprs = [
            sort_key_expr(
                field=k,
                column_types=types,
                model_type=self.model_type,
                nested_field_hints=self.nested_field_hints,
                table_alias=alias,
            )
            for k, _, _ in normalized
        ]

        never_null = [sort_key_not_null(k, types) for k in sort_keys]
        seek_params: list[Any] = []
        where_fin = where_base

        if use_after or use_before:
            token = str(c["after" if use_after else "before"])
            tv = validate_cursor_token(
                token,
                sort_keys=sort_keys,
                directions=directions,
                nulls=nulls,
                binding=document_cursor_binding(self, filters),
            )

            seek_sql, seek_params = build_seek_condition(
                exprs,
                directions,
                tv,
                "before" if use_before else "after",
                nulls=nulls,
                not_null=never_null,
            )
            where_fin = sql.SQL("({} AND ({}))").format(where_base, seek_sql)
            params = list(params) + seek_params  # type: ignore[operator]

        order_fwd = build_order_by_sql(
            exprs, directions, nulls=nulls, not_null=never_null, flip=False
        )
        order_bwd = build_order_by_sql(
            exprs, directions, nulls=nulls, not_null=never_null, flip=True
        )

        roots = list(dict.fromkeys(key.split(".", 1)[0] for key in sort_keys))
        extra: list[str] = []

        if with_seek_values:
            # Every sort key's column, even one the returned model leaves out, so the page's
            # own statement carries the values a token seeks from.
            base = self.return_columns(return_model)
            extra = [root for root in roots if root not in base]
            cols = self._build_return_clause(base + extra, None)

        else:
            cols = self.return_clause(return_model, return_fields)

        stmt = sql.SQL("SELECT {cols} FROM {table} WHERE {where}").format(
            cols=cols,
            table=(await self._qname()).ident(),
            where=where_fin,
        )
        o_sql = order_fwd if not use_before else order_bwd
        stmt = sql.SQL("{} ORDER BY {}").format(stmt, o_sql)  # type: ignore[assignment]
        plim = int(lim) + 1
        stmt = sql.SQL("{} LIMIT {}").format(stmt, sql.Placeholder())  # type: ignore[assignment]
        params = list(params)  # type: ignore[assignment]
        params.append(plim)

        raw_rows = list(await self._read_all(stmt, params, row_factory="dict"))

        if use_before:
            raw_rows = list(reversed(raw_rows))

        seek_values = (
            [{root: row.get(root) for root in roots} for row in raw_rows]
            if with_seek_values
            else []
        )

        if extra:
            # Trusted decoding refuses a column its model does not declare.
            raw_rows = [{k: v for k, v in row.items() if k not in extra} for row in raw_rows]

        return raw_rows, seek_values

    # ....................... #

    async def count(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        *,
        parsed: QueryExpr | None = None,
    ) -> int:
        # tenant id supplied by where clause
        where, params = await self.where_clause(filters, parsed=parsed)

        stmt = sql.SQL("SELECT COUNT(*) FROM {table} WHERE {where}").format(
            table=(await self._qname()).ident(),
            where=where,
        )

        res = await self._read_value(stmt, params, default=0)

        return int(res)
