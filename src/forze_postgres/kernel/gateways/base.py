"""Base gateway classes for Postgres-backed CRUD operations."""

from forze_postgres._compat import require_psycopg

require_psycopg()

# ....................... #

from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from decimal import Decimal
from functools import partial
from typing import Any, Final, final
from uuid import UUID

import attrs
import orjson
from psycopg import sql
from psycopg.adapt import PyFormat
from psycopg.types.json import Json, Jsonb
from pydantic import BaseModel

from forze.application.contracts.querying import (
    QueryExpr,
    QueryFilterExpression,
    QueryFilterExpressionParser,
    QueryFilterLimits,
    QuerySortExpression,
    resolve_sort_keys,
)
from forze.application.contracts.tenancy import TENANT_ID_FIELD
from forze.application.integrations.persistence import (
    FilterParserMixin,
    ModelCodecGatewayMixin,
    TenantResolvedRelationMixin,
)
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict, MappingConverter, OnceCell, projection_roots
from forze.base.serialization import ModelCodec, default_model_codec, enum_values
from forze.domain.constants import ID_FIELD
from forze_postgres.kernel.catalog.introspect import (
    PostgresColumnTypes,
    PostgresIntrospector,
    PostgresType,
)
from forze_postgres.kernel.client import PostgresClientPort
from forze_postgres.kernel.relation import (
    RelationSpec,
    is_static_relation,
    resolve_postgres_qname,
)
from forze_postgres.kernel.sql.query.nested import sort_key_expr, sort_key_not_null
from forze_postgres.kernel.sql.query.render import PsycopgFilterSqlCache, PsycopgValueCoercer

# ----------------------- #

_WRITE_VALUE_COERCER = PsycopgValueCoercer()


def _json_write_default(obj: Any) -> Any:
    """``orjson`` fallback for JSON column payloads.

    A ``Decimal`` is stored as its exact string form — a float would round it, and the
    nested-filter path extracts JSON leaves as text and casts (``::numeric``) anyway, so
    string storage compares numerically in filters and round-trips exactly through
    Pydantic. Everything else stays a hard error rather than being silently stringified.
    """

    if isinstance(obj, Decimal):
        return str(obj)

    raise TypeError(f"Type is not JSON serializable: {type(obj).__name__}")


def _json_write_dumps(v: Any) -> bytes:
    return orjson.dumps(v, default=_json_write_default)


def _as_it_is(v: Any) -> Any:
    """A value of a column the write does not coerce: one the relation does not type."""

    return v


ID_ARRAY: Final[sql.Composable] = sql.SQL("{}::uuid[]").format(
    sql.Placeholder(format=PyFormat.BINARY)
)
"""The parameter an array of document ids binds to: in binary, which psycopg encodes and
Postgres reads several times faster than text, cast to ``uuid[]``, which also takes ``str`` ids
and an empty list. A document id is a ``uuid``; on a column of any other type a by-id statement
fails, as every one did before (``text = uuid``)."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class PostgresQualifiedName:
    """Immutable schema-qualified Postgres identifier.

    Provides helpers to produce :mod:`psycopg.sql` composables for safe
    query interpolation.
    """

    schema: str
    """Postgres schema name."""

    name: str
    """Postgres relation (e.g. table, view, materialized view, index, etc.) name."""

    # ....................... #

    def ident(self) -> sql.Composable:
        """Construct an identifier SQL expression for the qualified name."""

        return sql.SQL(".").join([sql.Identifier(self.schema), sql.Identifier(self.name)])

    # ....................... #

    def string(self) -> str:
        """Construct a string representation of the qualified name."""

        return f"{self.schema}.{self.name}"

    # ....................... #

    def literal(self) -> sql.Composable:
        """Construct a literal SQL expression for the qualified name."""

        return sql.Literal(f"{self.schema}.{self.name}")


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresGateway[M: BaseModel](
    ModelCodecGatewayMixin[M],
    FilterParserMixin[M],
    TenantResolvedRelationMixin,
):
    """Base gateway providing shared query-building helpers for a single Postgres relation."""

    relation: RelationSpec
    """Static ``(schema, relation)`` or tenant-scoped resolver."""

    client: PostgresClientPort
    """Shared :class:`~forze_postgres.kernel.client.PostgresClientPort` instance."""

    model_type: type[M]
    """Pydantic model used for deserialization."""

    codec: ModelCodec[M, Any] = attrs.field(kw_only=True, eq=False, repr=False)
    """Row decode/encode codec."""

    introspector: PostgresIntrospector
    """Postgres introspector instance."""

    nested_field_hints: Mapping[str, type[Any]] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Optional per-path Python types when read-model annotations are ambiguous.

    Copied read-only at construction: the filter SQL memo keys on the filter's shape
    alone, so a hint changed later in the caller's mapping must not reach the gateway."""

    lenient_read_fields: frozenset[str] = attrs.field(factory=frozenset)
    """Read-model fields not stored on this relation; excluded from the read
    projection and decode bounds (see ``DocumentSpec.lenient_read_fields``)."""

    sealed_fields: frozenset[str] = attrs.field(factory=frozenset)
    """Fields stored as ciphertext (``FieldEncryption.encrypted | .searchable``). They have
    no usable order at rest, so they are refused as sort keys — ``ORDER BY`` on one silently
    returns ciphertext order, and a keyset cursor would carry the raw value in its token."""

    write_omit_fields: frozenset[str] = attrs.field(factory=frozenset)
    """Domain fields not stored on this relation; stripped from every write payload
    (see ``DocumentSpec.write_omit_fields``). A write gateway also sets these as
    :attr:`lenient_read_fields` so the RETURNING/read-back projection skips them."""

    filter_table_alias: str | None = attrs.field(default=None)
    """SQL alias for the filtered relation (e.g. search projection ``v``)."""

    find_many_implicit_limit: int | None = 10_000
    """When ``limit`` is omitted on :meth:`~forze_postgres.kernel.gateways.read.PostgresReadGateway.find_many` (and ``find_many_aggregates``), cap rows at this count.

    ``None`` disables the cap (unbounded reads). Defaults to ``10_000`` to reduce
    accidental full-table scans in application code. When the cap actually truncates a
    result (more rows exist), a warning is logged — the read is not silent — so pass an
    explicit ``limit`` or paginate to read past it.
    """

    filter_limits: QueryFilterLimits | None = attrs.field(default=None)
    """Optional filter DSL abuse limits."""

    session_values: Callable[[], Mapping[str, str]] | None = attrs.field(default=None)
    """On a route with row-level security: the transaction-local settings every statement
    carries, resolved per call, refusing when one cannot be resolved. ``None`` otherwise."""

    rls_check: Callable[["PostgresQualifiedName"], Awaitable[None]] | None = attrs.field(
        default=None
    )
    """Refuses unless row-level security is active on the table the relation resolves to."""

    # ....................... #

    _qname_cell: OnceCell[PostgresQualifiedName] = attrs.field(
        factory=OnceCell,
        init=False,
        eq=False,
        repr=False,
    )

    _return_clause_cache: dict[
        tuple[type[BaseModel] | None, str | None],
        sql.Composable,
    ] = attrs.field(
        factory=dict,
        init=False,
        eq=False,
        repr=False,
        hash=False,
    )
    """Per-gateway memo of column-list composables for the non-projection cases
    (default read fields / explicit ``return_type``), keyed by ``(return_type, alias)``.
    Schema-independent (derived from read-model field names), so it is safe for the
    gateway's lifetime. Explicit ``return_fields`` projections are not cached."""

    _filter_sql_cache: PsycopgFilterSqlCache = attrs.field(
        default=attrs.Factory(
            lambda self: PsycopgFilterSqlCache(
                model_type=self.model_type,
                nested_field_hints=self.nested_field_hints,
            ),
            takes_self=True,
        ),
        init=False,
        eq=False,
        repr=False,
        hash=False,
    )
    """Per-gateway memo of rendered filter SQL by filter shape, bounded (see
    :class:`~forze_postgres.kernel.sql.query.render.PsycopgFilterSqlCache`)."""

    filter_parser: QueryFilterExpressionParser = attrs.field(
        default=attrs.Factory(lambda self: self.build_filter_parser(), takes_self=True),
        init=False,
    )
    """Parser built from :attr:`filter_limits` during initialization."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        cap = self.find_many_implicit_limit

        if cap is not None and cap < 1:
            raise exc.internal("find_many_implicit_limit must be at least 1 when set")

    # ....................... #

    async def _rls_values(self) -> Mapping[str, str] | None:
        """On a route with row-level security, the settings for this call, once the table is
        proven to have RLS active; ``None`` on any other route.

        The values are resolved before any statement, so a missing one refuses the call with
        nothing run.
        """

        if self.session_values is None:
            return None

        values = self.session_values()
        await self._qname()  # proves RLS active on the table before any statement runs

        return values

    # ....................... #

    @asynccontextmanager
    async def _rls(self) -> AsyncGenerator[None]:
        """On a route with row-level security, run the body's statements with the route's
        settings set before each one, in a transaction; otherwise run it as it is."""

        values = await self._rls_values()

        if values is None:
            yield
            return

        async with self.client.local_settings(values):
            # Checked again inside the scope: a routed client's scope keeps one tenant client
            # for every call nested in it, so this checks the client the body's statements
            # run on, even if a rotation replaced the one checked above.
            await self._qname()
            yield

    # ....................... #

    def ident_pk(self) -> sql.Composable:
        return sql.Identifier(ID_FIELD)

    # ....................... #

    def ident_tenant_id(self) -> sql.Composable:
        return sql.Identifier(TENANT_ID_FIELD)

    # ....................... #

    async def _qname(self) -> PostgresQualifiedName:
        async def _factory() -> PostgresQualifiedName:
            return await resolve_postgres_qname(
                self.relation,
                self._tenant_id_for_resolve(),
            )

        table = await self._qname_cell.resolve(
            _factory,
            cache=is_static_relation(self.relation),
        )

        # Every resolution is checked, not one per call: a dynamic relation resolves again for
        # each statement, and the table a statement reads is the one that must have RLS active.
        if self.rls_check is not None:
            await self.rls_check(table)

        return table

    # ....................... #
    # Tenancy/schema compatibility (tenant column present, uuid, NOT NULL) is
    # verified by introspection in ``kernel.catalog.validation.validate_schema``.

    def _add_tenant_where(
        self,
        query: sql.Composable,
        params: list[Any],
        *,
        table_alias: str | None = None,
    ) -> tuple[sql.Composable, list[Any]]:
        """Add tenant ID filter to the query if gateway is tenant aware.

        :param table_alias: When set (e.g. ``"t"`` for ``UPDATE ... AS t``), qualify
            the tenant column so the predicate is unambiguous alongside other relations
            (e.g. ``FROM (VALUES ...) AS v``).
        """

        tenant_id = self.require_tenant_if_aware()

        if tenant_id is not None:
            ident = (
                sql.Identifier(table_alias, TENANT_ID_FIELD)
                if table_alias is not None
                else self.ident_tenant_id()
            )
            cond_sql = sql.SQL("{ident} = {value}").format(
                ident=ident,
                value=sql.Placeholder(),
            )
            query = sql.SQL(" AND ").join([query, cond_sql])
            params.append(tenant_id)

        return query, params

    # ....................... #
    # Tenancy/schema compatibility (tenant column present, uuid, NOT NULL) is
    # verified by introspection in ``kernel.catalog.validation.validate_schema``.

    def _add_tenant_id(self, data: JsonDict) -> JsonDict:
        """Add tenant ID to the data if gateway is tenant aware."""

        out = dict(data)

        tenant_id = self.require_tenant_if_aware()

        if tenant_id is not None:
            out[TENANT_ID_FIELD] = tenant_id

        return out

    # ....................... #

    async def where_clause(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        *,
        parsed: QueryExpr | None = None,
        table_alias: str | None = None,
    ) -> tuple[sql.Composable, list[Any]]:
        query = sql.SQL("TRUE")
        params: list[Any] = []

        expr = parsed if parsed is not None else self.compile_filters(filters)

        if expr is not None:
            types = await self.column_types()

            alias = self.filter_table_alias if table_alias is None else table_alias

            query, params = self._filter_sql_cache.render(  # type: ignore[assignment]
                expr,
                types=types,
                table_alias=alias,
            )

        query, params = self._add_tenant_where(query, params)  # type: ignore[assignment]

        return query, params

    # ....................... #

    async def order_by_clause(
        self,
        sorts: QuerySortExpression | None = None,
        *,
        table_alias: str | None = None,
    ) -> sql.Composable | None:
        if not sorts:
            return None

        types = await self.column_types()
        alias = self.filter_table_alias if table_alias is None else table_alias
        parts: list[sql.Composable] = []

        for field, direction, nulls in resolve_sort_keys(sorts, sealed=self.sealed_fields):
            if field.split(".", 1)[0] in self.lenient_read_fields:
                raise exc.precondition(
                    f"Sort field {field!r} is a lenient (non-stored) read field; "
                    "it has no column and cannot be sorted on.",
                    code="field_not_on_read_model",
                )

            key = sort_key_expr(
                field=field,
                column_types=types,
                model_type=self.model_type,
                nested_field_hints=self.nested_field_hints,
                table_alias=alias,
            )
            dir_st = sql.SQL("ASC") if direction == "asc" else sql.SQL("DESC")
            part = sql.SQL("{} {}").format(key, dir_st)

            if not sort_key_not_null(field, types):
                null_st = sql.SQL("NULLS FIRST") if nulls == "first" else sql.SQL("NULLS LAST")
                part = sql.SQL("{} {}").format(part, null_st)

            parts.append(part)

        return sql.SQL(", ").join(parts)

    # ....................... #

    def return_clause(
        self,
        return_type: type[BaseModel] | None = None,
        return_fields: Sequence[str] | None = None,
        *,
        table_alias: str | None = None,
    ) -> sql.Composable:
        """Build a SQL expression for selecting fields from a table.

        The non-projection cases (default read fields / explicit ``return_type``) are
        memoized per ``(return_type, table_alias)``: the field set is derived from
        read-model names and is fixed for the gateway's lifetime. Explicit
        ``return_fields`` projections are built each call (caller-controlled, possibly
        dynamic, so left uncached to keep the memo bounded).
        """

        if return_fields is not None and return_type is not None:
            raise exc.internal("Fields and model for mapping cannot be specified simultaneously")

        if return_fields is not None:
            return self._build_return_clause(list(return_fields), table_alias)

        cache_key = (return_type, table_alias)
        cached = self._return_clause_cache.get(cache_key)

        if cached is not None:
            return cached

        clause = self._build_return_clause(self.return_columns(return_type), table_alias)
        self._return_clause_cache[cache_key] = clause

        return clause

    # ....................... #

    def return_columns(self, return_type: type[BaseModel] | None = None) -> list[str]:
        """The columns a read decoding into *return_type* (the read model when ``None``) selects."""

        if return_type is None:
            return list(self.read_fields)

        # Drop lenient fields (no column) just like the default-read path, so a return_type
        # carrying one hydrates from its default instead of being rejected as an unknown
        # projection field.
        return [
            f
            for f in default_model_codec(return_type).stored_field_names(include_computed=False)
            if f not in self.lenient_read_fields
        ]

    # ....................... #

    def _build_return_clause(
        self,
        use: list[str],
        table_alias: str | None,
    ) -> sql.Composable:
        # A dotted projection path (``contract.reg_number``) selects its whole root column;
        # the nested leaf is reshaped out of the fetched JSONB in Python afterwards (the
        # caller materializes rows via ``build_projection``). So validate and emit by root.
        roots = projection_roots(use)

        if bad := [f for f in roots if f not in self.read_fields]:
            raise exc.precondition(
                f"Unknown projection field(s): {bad}.", code="field_not_on_read_model"
            )

        return sql.SQL(", ").join(
            sql.Identifier(f) if table_alias is None else sql.Identifier(table_alias, f)
            for f in roots
        )

    # ....................... #

    async def column_types(self) -> PostgresColumnTypes:
        qname = await self._qname()

        return await self.introspector.get_column_types(
            schema=qname.schema,
            relation=qname.name,
        )

    # ....................... #

    def adapt_value_for_write(self, v: Any, *, t: PostgresType | None) -> Any:
        if t is None:
            return v

        # A member as its value, which the read model decodes: ``str()`` names a plain member
        # (``Status.OPEN``), and psycopg dumps its bare name. Before the ``None`` check, so a
        # member whose value is ``None`` is SQL ``NULL``, not JSON ``null``.
        v = enum_values(v)

        if v is None:
            return None

        # Before the array branch: a ``jsonb[]`` / ``json[]`` element needs its wrapper too.
        if t.base in {"jsonb", "json"}:
            wrapper = Jsonb if t.base == "jsonb" else Json

            if not t.is_array:
                return wrapper(v, dumps=_json_write_dumps)

            # A mapping would be written as its keys, a string as its characters.
            if not isinstance(v, (list, tuple)):
                raise exc.configuration(
                    f"A {t.base}[] column takes a list, not {type(v).__name__}."
                )

            # A ``None`` element is an SQL ``NULL`` in the array, not a JSON ``null``.
            return [None if x is None else wrapper(x, dumps=_json_write_dumps) for x in v]

        if t.is_array:
            elem_t = PostgresType(base=t.base, is_array=False, not_null=True)
            return _WRITE_VALUE_COERCER.array(
                v,
                t=elem_t,
                raise_on_scalar_t=False,
            )

        return _WRITE_VALUE_COERCER.scalar(v, t=t)

    # ....................... #

    def _write_adapter(self, t: PostgresType | None) -> Callable[[Any], Any]:
        """:meth:`adapt_value_for_write` for a column of type *t*, worked out once per column:
        a value its coercion would return as it is goes straight through, and any other value
        takes :meth:`adapt_value_for_write` itself."""

        if t is None:
            return _as_it_is

        adapt = partial(self.adapt_value_for_write, t=t)

        if t.base in {"jsonb", "json"}:
            return adapt

        # The type the coercion converts by: an array's element type, as the coercion makes it.
        kept = _WRITE_VALUE_COERCER.kept(
            PostgresType(base=t.base, is_array=False, not_null=True) if t.is_array else t
        )

        if t.is_array:
            # Rebuilt as a new list either way, each element as the scalar coercion leaves it.
            def adapt_array(v: Any) -> Any:
                if type(v) is list and all(x is None or kept(x) for x in v):  # pyright: ignore[reportUnknownVariableType]
                    return list(v)  # pyright: ignore[reportUnknownArgumentType]

                return adapt(v)

            return adapt_array

        def adapt_scalar(v: Any) -> Any:
            return v if v is None or kept(v) else adapt(v)

        return adapt_scalar

    # ....................... #

    async def adapt_payload_for_write(
        self,
        payload: JsonDict,
        *,
        create: bool = False,
    ) -> JsonDict:
        types = await self.column_types()
        out: JsonDict = {
            k: self.adapt_value_for_write(v, t=types.get(k))
            for k, v in payload.items()
            if k not in self.write_omit_fields
        }

        if create:
            out = self._add_tenant_id(out)

        return out

    # ....................... #

    async def adapt_many_payload_for_write(
        self,
        payloads: Sequence[JsonDict],
        *,
        create: bool = False,
    ) -> Sequence[JsonDict]:
        types = await self.column_types()
        omit = self.write_omit_fields
        adapters = {k: self._write_adapter(t) for k, t in types.items()}
        out = [
            {k: adapters.get(k, _as_it_is)(v) for k, v in payload.items() if k not in omit}
            for payload in payloads
        ]

        # Each row is a fresh dict, so the tenant goes in place, resolved once for the batch.
        if create and out and (tenant_id := self.require_tenant_if_aware()) is not None:
            for payload in out:
                payload[TENANT_ID_FIELD] = tenant_id

        return out

    # ....................... #

    async def _fetch_domain_by_pk(
        self,
        pk: UUID,
        *,
        for_update: bool = False,
    ) -> M:
        """Load a domain row from the write relation inside the current transaction."""

        where = sql.SQL("{pk} = {val}").format(
            pk=self.ident_pk(),
            val=sql.Placeholder(),
        )
        params: list[Any] = [pk]
        where, params = self._add_tenant_where(where, params)  # type: ignore[assignment]
        lock_sql = sql.SQL(" FOR UPDATE") if for_update else sql.SQL("")

        qname = await self._qname()
        stmt = sql.SQL("SELECT {ret} FROM {table} WHERE {where}{lock}").format(
            ret=self.return_clause(),
            table=qname.ident(),
            where=where,
            lock=lock_sql,
        )

        row = await self.client.fetch_one(
            stmt,
            params,
            row_factory="dict",
            commit=False,
        )

        if row is None:
            raise exc.not_found(f"Record not found: {pk!s}")

        return self._decode_row(row)

    # ....................... #

    async def _fetch_domains_by_pks(
        self,
        pks: Sequence[UUID],
        *,
        for_update: bool = False,
        missing_ok: bool = False,
    ) -> Sequence[M]:
        """Load domain rows for *pks* from the write relation, preserving input order.

        A missing row is ``not_found`` unless *missing_ok*, which skips it instead.
        """

        if not pks:
            return []

        where = sql.SQL("{pk} = ANY({arr})").format(
            pk=self.ident_pk(),
            arr=ID_ARRAY,
        )
        params: list[Any] = [list(pks)]
        where, params = self._add_tenant_where(where, params)  # type: ignore[assignment]
        lock_sql = sql.SQL(" FOR UPDATE") if for_update else sql.SQL("")

        qname = await self._qname()
        stmt = sql.SQL("SELECT {ret} FROM {table} WHERE {where}{lock}").format(
            ret=self.return_clause(),
            table=qname.ident(),
            where=where,
            lock=lock_sql,
        )

        rows = await self.client.fetch_all(
            stmt,
            params,
            row_factory="dict",
            commit=False,
        )

        by_id: dict[UUID, JsonDict] = {}

        for row in rows:
            raw_id = row[ID_FIELD]
            doc_id = raw_id if isinstance(raw_id, UUID) else UUID(str(raw_id))
            by_id[doc_id] = row

        out: list[M] = []

        for pk in pks:
            row_by_id = by_id.get(pk)

            if row_by_id is None:
                if missing_ok:
                    continue

                raise exc.not_found(f"Record not found: {pk!s}")

            out.append(self._decode_row(row_by_id))

        return out
