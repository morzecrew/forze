"""Postgres catalog introspection with in-memory caching."""

from forze_postgres._compat import require_psycopg

require_psycopg()

# ....................... #

import hashlib
import json
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Any, TypeVar, cast, final

import attrs
from psycopg import sql

from forze.base.exceptions import exc
from forze.base.primitives import CachedInflightLane, CacheLane, InflightLane, JsonDict
from forze_postgres.kernel.client import PostgresClientPort

from .types import (
    ExclusionConstraintInfo,
    ForeignKeyInfo,
    IndexShapeInfo,
    PartitionCoverage,
    PostgresColumnTypes,
    PostgresIndexEngine,
    PostgresIndexInfo,
    PostgresRelationKind,
    PostgresRelationTriggers,
    PostgresType,
    TriggerInfo,
    UniqueIndexInfo,
)
from .utils import (
    extract_index_expr_from_indexdef,
    index_expr_uses_to_tsvector,
    normalize_pg_type,
)

# ----------------------- #

CacheKey = tuple[str, str, str]
T_co = TypeVar("T_co")

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class PostgresIntrospector:
    """Cached introspector that queries Postgres system catalogs.

    Compared and hashed by identity: each instance is its own cache, so it can key a
    :class:`weakref.WeakKeyDictionary` of state scoped to it.

    Results for relations, columns, and indexes are cached in-memory
    and can be selectively invalidated via :meth:`invalidate_relation`,
    :meth:`invalidate_index`, or fully cleared with :meth:`clear`.

    When :attr:`cache_ttl` is set, cached entries expire after that duration
    (monotonic clock) and are transparently reloaded on the next access.
    """

    client: PostgresClientPort = attrs.field(on_setattr=attrs.setters.frozen)
    """Database client used for catalog queries."""

    cache_partition_key: Callable[[], str | None] | None = None
    """When set, scope cache keys by the returned string (e.g. current tenant id).

    Use with database-per-tenant routing so relation and index metadata cached
    for one tenant are not reused for another. If this is set and the callable
    returns ``None``, introspection raises :class:`exc.internal`.
    """

    cache_ttl: timedelta | None = None
    """When set, drop cached relation, column, and index entries after this duration.

    Uses a monotonic clock per process. ``None`` keeps entries until
    :meth:`invalidate_relation`, :meth:`invalidate_index`, or :meth:`clear`.
    """

    max_cache_entries_per_kind: int | None = None
    """When set, cap each of the relation, column, and index caches at this many keys.

    When a cap is exceeded, the oldest inserted key in that cache is evicted
    (FIFO by insertion order). ``None`` means unbounded per-kind growth.

    These lanes are keyed by ``(schema, relation, partition)``, so their cardinality
    is bounded by the schema (x tenant); they default to unbounded for that reason.
    The filtered-row-estimate lane is the exception — see
    :attr:`max_filtered_estimate_entries`.
    """

    max_filtered_estimate_entries: int | None = 2048
    """Cap on the filtered-row-estimate cache, defaulting to a bounded value.

    Unlike the schema-keyed metadata lanes, this lane is keyed by a hash of the
    ``WHERE`` clause and its parameters, so every distinct filter is a new,
    permanent key — left uncapped it grows without bound in a long-lived,
    high-filter-cardinality (or multi-tenant) process. A FIFO eviction here just
    re-runs one ``EXPLAIN`` estimate. ``None`` disables this dedicated cap, falling
    back to :attr:`max_cache_entries_per_kind`. When both are set the tighter wins.
    """

    # ....................... #

    __inflight: InflightLane[Any] = attrs.field(factory=InflightLane, init=False)
    __coalesce: CachedInflightLane[CacheKey, Any] = attrs.field(
        factory=CachedInflightLane, init=False
    )
    __relation_lane: CacheLane[CacheKey, PostgresRelationKind] = attrs.field(init=False)
    __column_lane: CacheLane[CacheKey, PostgresColumnTypes] = attrs.field(init=False)
    __trigger_lane: CacheLane[CacheKey, PostgresRelationTriggers] = attrs.field(
        init=False,
    )
    __pk_lane: CacheLane[CacheKey, tuple[str, ...]] = attrs.field(init=False)
    __unique_sets_lane: CacheLane[CacheKey, tuple[tuple[str, ...], ...]] = attrs.field(
        init=False,
    )
    __index_lane: CacheLane[CacheKey, PostgresIndexInfo] = attrs.field(init=False)
    __row_estimate_lane: CacheLane[CacheKey, int] = attrs.field(init=False)
    __filtered_row_estimate_lane: CacheLane[CacheKey, int] = attrs.field(init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        mx = self.max_cache_entries_per_kind

        if mx is not None and mx < 1:
            raise exc.configuration("max_cache_entries_per_kind must be at least 1 when set")

        mfe = self.max_filtered_estimate_entries

        if mfe is not None and mfe < 1:
            raise exc.configuration("max_filtered_estimate_entries must be at least 1 when set")

        # The filtered-row-estimate lane honours its own (bounded-by-default) cap;
        # when a per-kind cap is also set, the tighter of the two applies.
        if mfe is None:
            filtered_cap = mx
        elif mx is None:
            filtered_cap = mfe
        else:
            filtered_cap = min(mx, mfe)

        ttl = self._ttl_seconds()

        self.__relation_lane = CacheLane(
            max_entries=mx,
            ttl_seconds=ttl,
        )
        self.__column_lane = CacheLane(
            max_entries=mx,
            ttl_seconds=ttl,
        )
        self.__trigger_lane = CacheLane(
            max_entries=mx,
            ttl_seconds=ttl,
        )
        self.__pk_lane = CacheLane(
            max_entries=mx,
            ttl_seconds=ttl,
        )
        self.__unique_sets_lane = CacheLane(
            max_entries=mx,
            ttl_seconds=ttl,
        )
        self.__index_lane = CacheLane(
            max_entries=mx,
            ttl_seconds=ttl,
        )
        self.__row_estimate_lane = CacheLane(
            max_entries=mx,
            ttl_seconds=ttl,
        )
        self.__filtered_row_estimate_lane = CacheLane(
            max_entries=filtered_cap,
            ttl_seconds=ttl,
        )

    # ....................... #

    @staticmethod
    def __normalize_schema(schema: str | None) -> str:
        return schema or "public"

    # ....................... #

    def require_partition(self) -> None:
        """Check that a read can run now: when reads are partitioned by a key, such as the
        bound tenant, that key is bound.

        :raises CoreException: ``internal``, code ``introspection_partition_required``, when
            it is not.
        """

        self._partition()

    def _partition(self) -> str:
        if self.cache_partition_key is None:
            return ""

        p = self.cache_partition_key()

        if p is None:
            raise exc.internal(
                "Postgres introspection requires a cache partition (e.g. tenant id)",
                code="introspection_partition_required",
            )

        return p

    # ....................... #

    def _rel_key(self, schema: str, relation: str) -> CacheKey:
        return (self._partition(), schema, relation)

    def _idx_key(self, schema: str, index: str) -> CacheKey:
        return (self._partition(), schema, index)

    # ....................... #

    def _ttl_seconds(self) -> float | None:
        if self.cache_ttl is None:
            return None

        res = self.cache_ttl.total_seconds()

        if res <= 0:
            raise exc.configuration("Cache TTL must be positive")

        return res

    # ....................... #

    async def _read_relation_kind(
        self,
        schema: str,
        relation: str,
    ) -> PostgresRelationKind | None:
        stmt = sql.SQL(
            """
            SELECT c.relkind
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = {schema}
                AND c.relname = {relation}
            LIMIT 1
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rk = await self.client.fetch_value(stmt, [schema, relation], default=None)

        if rk is None:
            return None

        match str(rk):
            case "r":
                return "table"

            case "v":
                return "view"

            case "m":
                return "materialized_view"

            case "p":
                return "partitioned_table"

            case _:
                return "other"

    # ....................... #

    async def _fetch_relation_kind(
        self,
        schema: str,
        relation: str,
        key: CacheKey,
    ) -> PostgresRelationKind:
        kind = await self._read_relation_kind(schema, relation)

        if kind is None:
            raise exc.internal(f"Relation not found: {schema}.{relation}")

        self.__relation_lane.store(key, kind)

        return kind

    # ....................... #

    async def find_relation(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> PostgresRelationKind | None:
        """The kind of *relation*, or ``None`` when it does not exist.

        Uncached, unlike :meth:`get_relation`: a missing relation is an answer here rather
        than an error, and a schema diff asks once per relation. Like the cached reads, it
        needs the partition when reads are partitioned (:meth:`require_partition`).
        """

        self.require_partition()

        return await self._read_relation_kind(self.__normalize_schema(schema), relation)

    # ....................... #

    async def get_relation(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> PostgresRelationKind:
        """Return the :data:`PostgresRelationKind` of a relation, using the cache when available.

        :param schema: Schema name (defaults to ``"public"`` when ``None``).
        :param relation: Relation (table/view) name.
        :returns: Classified relation kind.
        :raises exc.internal: If the relation does not exist.
        """

        schema = self.__normalize_schema(schema)
        key = self._rel_key(schema, relation)

        return await self.__coalesce.coalesce(
            inflight_key=("pg_rel_kind", *key),
            cache_key=key,
            lane=self.__relation_lane,
            factory=lambda: self._fetch_relation_kind(schema, relation, key),
        )

    # ....................... #

    async def require_relation(
        self,
        *,
        schema: str | None,
        relation: str,
        allow: tuple[PostgresRelationKind, ...] = (
            "table",
            "view",
            "materialized_view",
            "partitioned_table",
        ),
    ) -> PostgresRelationKind:
        """Assert that a relation exists and its kind is in *allow*.

        :param schema: Schema name (defaults to ``"public"`` when ``None``).
        :param relation: Relation name.
        :param allow: Acceptable relation kinds.
        :returns: The validated relation kind.
        :raises exc.internal: If the relation kind is not in *allow*.
        """

        kind = await self.get_relation(schema=schema, relation=relation)

        if kind not in allow:
            schema = self.__normalize_schema(schema)

            raise exc.internal(
                f"Unsupported relation kind for {schema}.{relation}: {kind} (allowed: {allow})"
            )

        return kind

    # ....................... #

    async def _fetch_column_types_uncached(
        self,
        schema: str,
        relation: str,
        key: CacheKey,
    ) -> PostgresColumnTypes:
        await self.require_relation(schema=schema, relation=relation)

        stmt = sql.SQL(
            """
            WITH rel AS (
              SELECT c.oid
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = {schema}
                AND c.relname = {relation}
              LIMIT 1
            )
            SELECT
              a.attnum,
              a.attname AS column_name,
              CASE
                WHEN t.typcategory = 'A' AND t.typelem <> 0
                  THEN format_type(t.typelem, a.atttypmod)
                ELSE NULL
              END AS array_elem_type,
              format_type(a.atttypid, a.atttypmod) AS full_type,
              -- Not typelem <> 0 alone: name and point have an element type too.
              (t.typcategory = 'A' AND t.typelem <> 0) AS is_array,
              a.attnotnull AS not_null
            FROM rel
            JOIN pg_attribute a ON a.attrelid = rel.oid
            JOIN pg_type t ON t.oid = a.atttypid
            WHERE a.attnum > 0
              AND NOT a.attisdropped
            ORDER BY a.attnum
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        if not rows:
            raise exc.internal(f"Relation has no columns: {schema}.{relation}")

        out: dict[str, PostgresType] = {}

        for r in rows:
            col = cast(str, r["column_name"])
            is_array = bool(r["is_array"])
            not_null = bool(r["not_null"])

            if is_array:
                elem = r["array_elem_type"]

                if not elem:
                    base = normalize_pg_type(str(r["full_type"]).removesuffix("[]"))

                else:
                    base = normalize_pg_type(str(elem))

            else:
                base = normalize_pg_type(str(r["full_type"]))

            out[col] = PostgresType(
                base=base,
                is_array=is_array,
                not_null=not_null,
                formatted=str(r["full_type"]),
            )

        self.__column_lane.store(key, out)

        return out

    # ....................... #

    async def get_column_types(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> PostgresColumnTypes:
        """Return the column type map for a relation, using the cache when available.

        :param schema: Schema name (defaults to ``"public"`` when ``None``).
        :param relation: Relation name.
        :returns: Mapping of column names to :class:`PostgresType`.
        :raises exc.internal: If the relation does not exist or has no columns.
        """

        schema = self.__normalize_schema(schema)
        key = self._rel_key(schema, relation)

        return await self.__coalesce.coalesce(
            inflight_key=("pg_col_types", *key),
            cache_key=key,
            lane=self.__column_lane,
            factory=lambda: self._fetch_column_types_uncached(schema, relation, key),
        )

    # ....................... #

    async def _fetch_unique_index_columns_uncached(
        self,
        schema: str,
        relation: str,
        key: CacheKey,
    ) -> tuple[tuple[str, ...], ...]:
        """Load PK and UNIQUE column sets (plain btree columns only, no partial/expression)."""

        await self.require_relation(schema=schema, relation=relation)

        stmt = sql.SQL(
            """
            WITH rel AS (
              SELECT c.oid
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = {schema}
                AND c.relname = {relation}
              LIMIT 1
            )
            SELECT
              i.indisprimary AS is_primary,
              (
                SELECT COALESCE(
                  array_agg(a.attname ORDER BY u.ord),
                  ARRAY[]::text[]
                )
                FROM unnest(i.indkey) WITH ORDINALITY AS u(attnum, ord)
                JOIN pg_attribute a
                  ON a.attrelid = i.indrelid
                 AND a.attnum = u.attnum
                 AND NOT a.attisdropped
                -- INCLUDE columns sit past indnkeyatts and are no part of the key.
                WHERE u.attnum <> 0 AND u.ord <= i.indnkeyatts
              ) AS columns,
              EXISTS (
                SELECT 1 FROM unnest(i.indkey) AS k(attnum) WHERE k.attnum = 0
              ) AS has_expr_key,
              (i.indpred IS NOT NULL) AS is_partial,
              (i.indexprs IS NOT NULL) AS has_indexprs
            FROM pg_index i
            JOIN rel ON rel.oid = i.indrelid
            WHERE i.indisunique
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        sets: list[tuple[str, ...]] = []
        pk: tuple[str, ...] = ()

        for r in rows:
            if r.get("is_partial") or r.get("has_expr_key") or r.get("has_indexprs"):
                if r.get("is_primary"):
                    pk = ()

                continue

            raw_cols: list[str] = r.get("columns") or []
            cols = tuple(str(c) for c in raw_cols)

            if not cols:
                if r.get("is_primary"):
                    pk = ()
                continue

            sets.append(cols)

            if r.get("is_primary"):
                pk = cols

        unique_sets = tuple(sets)
        self.__unique_sets_lane.store(key, unique_sets)
        self.__pk_lane.store(key, pk)

        return unique_sets

    # ....................... #

    async def _load_unique_index_columns(
        self,
        *,
        schema: str,
        relation: str,
    ) -> tuple[tuple[str, ...], ...]:
        schema = self.__normalize_schema(schema)
        key = self._rel_key(schema, relation)

        hit = self.__unique_sets_lane.lookup(key)

        if hit is not None:
            return hit

        self.__pk_lane.invalidate(key)

        return await self.__inflight.run(
            ("pg_unique_sets", *key),
            lambda: self._fetch_unique_index_columns_uncached(schema, relation, key),
        )

    # ....................... #

    async def get_primary_key_columns(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[str, ...]:
        """Return primary-key column names in index order (empty when unmappable).

        Expression, partial, or missing primary indexes yield an empty tuple.
        """

        schema = self.__normalize_schema(schema)
        key = self._rel_key(schema, relation)
        hit = self.__pk_lane.lookup(key)

        if hit is not None:
            return hit

        await self._load_unique_index_columns(schema=schema, relation=relation)

        return self.__pk_lane.lookup(key) or ()

    # ....................... #

    async def unique_indexes(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[UniqueIndexInfo, ...]:
        """Every UNIQUE index on *relation* that actually enforces writes today.

        The sibling of :meth:`constraint_exists_for_columns`, which answers a different
        question: that one reports column *sets in index order* for a planner-usable
        conflict target and drops anything partial. This one describes each index in the terms a
        declared storage guarantee is checked against, which is why it keeps what the other
        discards — the predicate, and how nulls compare.

        Three things the catalog distinguishes and a naive query does not:

        * ``indisvalid`` / ``indisready`` / ``indislive``. A ``CREATE UNIQUE INDEX
          CONCURRENTLY`` that failed leaves an index row behind that enforces nothing; taking
          it as a satisfied guarantee is the worst possible reading of the catalog, because it
          is exactly the state a failed migration leaves.
        * ``INCLUDE`` columns. They sit in ``indkey`` past ``indnkeyatts`` and take no part in
          uniqueness, so ``UNIQUE (a, b) INCLUDE (updated_at)`` enforces the same property as
          ``UNIQUE (a, b)`` and has to read as the same set here.
        * ``indnullsnotdistinct``. Postgres treats nulls as distinct by default, so an ordinary
          unique index does *not* refuse two rows that share a tuple containing one. Requires
          Postgres 15 or later; the repository already depends on 16-and-later behaviour
          elsewhere.
        * ``condeferred``, on the constraint the index backs, if any. A ``DEFERRABLE INITIALLY
          DEFERRED`` constraint is checked at commit, not per statement. The join is to the
          index's *own* constraint: ``conindid`` is also set on a foreign key in another table
          that references the index, and a deferred foreign key says nothing about when this
          uniqueness is checked.

        Expression indexes are skipped: their key is a computed value, not a column, and a
        guarantee names columns.

        Uncached: it runs once per relation at startup, and a lane would cost more to keep
        coherent than the query costs to repeat.
        """

        schema = self.__normalize_schema(schema)
        await self.require_relation(schema=schema, relation=relation)

        stmt = sql.SQL(
            """
            WITH rel AS (
              SELECT c.oid
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = {schema}
                AND c.relname = {relation}
              LIMIT 1
            )
            SELECT (
              SELECT COALESCE(array_agg(a.attname), ARRAY[]::text[])
              FROM unnest(i.indkey[0:i.indnkeyatts - 1]) AS u(attnum)
              JOIN pg_attribute a
                ON a.attrelid = i.indrelid
               AND a.attnum = u.attnum
               AND NOT a.attisdropped
              WHERE u.attnum <> 0
            ) AS columns,
            pg_get_expr(i.indpred, i.indrelid) AS predicate,
            i.indnullsnotdistinct AS nulls_not_distinct,
            COALESCE(c.condeferred, false) AS initially_deferred,
            i.indexrelid::regclass::text AS name,
            i.indisprimary AS is_primary
            FROM pg_index i
            JOIN rel ON rel.oid = i.indrelid
            LEFT JOIN pg_constraint c
              ON c.conindid = i.indexrelid
             AND c.conrelid = i.indrelid
             AND c.contype IN ('u', 'p')
            WHERE i.indisunique
              AND i.indisvalid
              AND i.indisready
              AND i.indislive
              AND i.indexprs IS NULL
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        found: list[UniqueIndexInfo] = []

        for row in rows:
            # Never empty in practice: the query drops expression indexes, so every key
            # attribute resolves to a real column. No guard for it — an empty set could only
            # match an empty guarantee, and the vocabulary refuses one at construction.
            columns = frozenset(str(column) for column in (row.get("columns") or []))  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
            predicate = row.get("predicate")

            found.append(
                UniqueIndexInfo(
                    columns=columns,
                    predicate=str(predicate) if predicate is not None else None,
                    nulls_not_distinct=bool(row.get("nulls_not_distinct")),
                    initially_deferred=bool(row.get("initially_deferred")),
                    name=str(row.get("name") or ""),
                    primary=bool(row.get("is_primary")),
                )
            )

        return tuple(found)

    # ....................... #

    async def indexes(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[IndexShapeInfo, ...]:
        """Every index on *relation*, valid or not, ordered by name.

        The listing a schema diff needs, where :meth:`unique_indexes` keeps only the indexes
        that enforce writes today: a failed ``CONCURRENTLY`` build has to be found to be
        rebuilt, and a non-unique scan index has to be found to be dropped when it is retired.

        Uncached, like :meth:`unique_indexes`.
        """

        schema = self.__normalize_schema(schema)
        await self.require_relation(schema=schema, relation=relation)

        stmt = sql.SQL(
            """
            WITH rel AS (
              SELECT c.oid
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = {schema}
                AND c.relname = {relation}
              LIMIT 1
            )
            SELECT
              ic.relname AS name,
              n.nspname AS schema,
              ARRAY(
                SELECT pg_get_indexdef(i.indexrelid, k, true)
                FROM generate_series(1, i.indnkeyatts) AS k
                ORDER BY k
              ) AS keys,
              ARRAY(
                SELECT i.indoption[k - 1]::int
                FROM generate_series(1, i.indnkeyatts) AS k
                ORDER BY k
              ) AS options,
              (i.indnatts - i.indnkeyatts) AS included,
              am.amname AS method,
              i.indisunique AS is_unique,
              i.indisprimary AS is_primary,
              i.indnullsnotdistinct AS nulls_not_distinct,
              pg_get_expr(i.indpred, i.indrelid) AS predicate,
              i.indisvalid AS is_valid,
              EXISTS (
                SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid
              ) AS backs_constraint,
              EXISTS (
                SELECT 1 FROM pg_constraint con
                WHERE con.conindid = i.indexrelid
                  AND con.conrelid = i.indrelid
                  AND con.contype IN ('u', 'p', 'x')
              ) AS owns_constraint,
              EXISTS (
                SELECT 1 FROM pg_constraint con
                WHERE con.conindid = i.indexrelid AND con.contype = 'f'
              ) AS referenced_by_foreign_key,
              NOT EXISTS (
                SELECT 1
                FROM unnest(i.indclass::oid[]) AS o(opclass)
                JOIN pg_opclass oc ON oc.oid = o.opclass
                WHERE NOT oc.opcdefault
              ) AS default_opclasses,
              NOT EXISTS (
                SELECT 1
                FROM generate_series(0, i.indnkeyatts - 1) AS k
                JOIN pg_attribute a
                  ON a.attrelid = i.indrelid
                 AND a.attnum = i.indkey[k]
                WHERE i.indkey[k] <> 0
                  AND i.indcollation[k] <> a.attcollation
              ) AS default_collations,
              i.indimmediate AS is_immediate
            FROM pg_index i
            JOIN rel ON rel.oid = i.indrelid
            JOIN pg_class ic ON ic.oid = i.indexrelid
            JOIN pg_namespace n ON n.oid = ic.relnamespace
            JOIN pg_am am ON am.oid = ic.relam
            ORDER BY ic.relname
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        found: list[IndexShapeInfo] = []

        for row in rows:
            options = [int(option) for option in row.get("options") or []]  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
            predicate = row.get("predicate")

            found.append(
                IndexShapeInfo(
                    name=str(row["name"]),
                    schema=str(row["schema"]),
                    keys=tuple(str(key) for key in row.get("keys") or []),  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
                    descending=tuple(bool(option & 1) for option in options),
                    nulls_first=tuple(bool(option & 2) for option in options),
                    included=int(row.get("included") or 0),
                    method=str(row["method"]),
                    unique=bool(row.get("is_unique")),
                    primary=bool(row.get("is_primary")),
                    nulls_not_distinct=bool(row.get("nulls_not_distinct")),
                    predicate=str(predicate) if predicate is not None else None,
                    valid=bool(row.get("is_valid")),
                    backs_constraint=bool(row.get("backs_constraint")),
                    owns_constraint=bool(row.get("owns_constraint")),
                    referenced_by_foreign_key=bool(row.get("referenced_by_foreign_key")),
                    default_opclasses=bool(row.get("default_opclasses")),
                    default_collations=bool(row.get("default_collations")),
                    immediate=bool(row.get("is_immediate")),
                )
            )

        return tuple(found)

    # ....................... #

    async def index_build_in_progress(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> bool:
        """Whether a ``CREATE INDEX`` or ``REINDEX`` may be running on *relation* now.

        Read from ``pg_stat_progress_create_index``. That view shows a role the table of
        another role's build only when it has the privileges of ``pg_read_all_stats``; without
        them the table reads as ``NULL``. Such a build counts as possibly on *relation*, so a
        role that cannot see which table a build is on gets ``True`` while any build runs in
        the database. An invalid index is then left alone rather than dropped under a build
        still writing it.
        """

        schema = self.__normalize_schema(schema)

        stmt = sql.SQL(
            """
            SELECT EXISTS (
              SELECT 1
              FROM pg_stat_progress_create_index p
              WHERE p.pid <> pg_backend_pid()
                AND p.datid = (SELECT oid FROM pg_database WHERE datname = current_database())
                AND (
                  p.relid IS NULL
                  OR p.relid = (
                    SELECT c.oid
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = {schema}
                      AND c.relname = {relation}
                    LIMIT 1
                  )
                )
            )
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        return bool(await self.client.fetch_value(stmt, [schema, relation], default=False))

    # ....................... #

    async def partitions(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[int, bool]:
        """How many partitions *relation* has, and whether one of them is its ``DEFAULT``.

        Uncached, like :meth:`indexes`: a schema diff asks once per relation. A relation that
        is not partitioned has none.
        """

        schema = self.__normalize_schema(schema)

        stmt = sql.SQL(
            """
            SELECT count(*), coalesce(bool_or(pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT'), false)
            FROM pg_inherits i
            JOIN pg_class c ON c.oid = i.inhrelid
            WHERE i.inhparent = (
                SELECT p.oid
                FROM pg_class p
                JOIN pg_namespace n ON n.oid = p.relnamespace
                WHERE n.nspname = {schema}
                  AND p.relname = {relation}
                LIMIT 1
            )
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        # An aggregate always returns its one row.
        count, has_default = await self.client.fetch_one(
            stmt, [schema, relation], row_factory="tuple"
        ) or (0, False)

        return int(count), bool(has_default)

    # ....................... #

    async def exclusion_constraints(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[ExclusionConstraintInfo, ...]:
        """Every EXCLUDE constraint on *relation*.

        The non-overlap sibling of :meth:`unique_indexes`, and shaped differently for a reason
        the catalog forces: an exclusion constraint's elements are expressions, so ``conkey``
        names only the plain columns among them and the range expression appears nowhere as
        structured data. ``pg_get_constraintdef`` is therefore the only place the bounds
        convention is recorded, and the validation reads it as text.

        No validity column: Postgres refuses ``NOT VALID`` on an EXCLUDE constraint and offers
        no concurrent build for one, so the invalid-index trap :meth:`unique_indexes` guards
        against has no counterpart here.

        Uncached, for the same reason as :meth:`unique_indexes` — once per relation at startup.
        """

        schema = self.__normalize_schema(schema)
        await self.require_relation(schema=schema, relation=relation)

        stmt = sql.SQL(
            """
            SELECT c.conname AS name,
                   pg_get_constraintdef(c.oid) AS definition,
                   c.condeferred AS initially_deferred,
                   (
                     SELECT COALESCE(array_agg(a.attname), ARRAY[]::text[])
                     FROM unnest(c.conkey) AS u(attnum)
                     JOIN pg_attribute a
                       ON a.attrelid = c.conrelid
                      AND a.attnum = u.attnum
                      AND NOT a.attisdropped
                   ) AS columns
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.contype = 'x'
              AND n.nspname = {schema}
              AND t.relname = {relation}
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        return tuple(
            ExclusionConstraintInfo(
                name=str(row.get("name")),
                columns=frozenset(str(column) for column in (row.get("columns") or [])),  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
                definition=str(row.get("definition") or ""),
                initially_deferred=bool(row.get("initially_deferred")),
            )
            for row in rows
        )

    # ....................... #

    async def foreign_keys(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[ForeignKeyInfo, ...]:
        """Every FOREIGN KEY constraint on *relation*, the referencing side.

        The reference sibling of :meth:`unique_indexes`. Each column is paired with the column it
        references, in key order, because ``(tenant_id, stage_id) → (tenant_id, id)`` and
        ``(stage_id, tenant_id) → (tenant_id, id)`` hold the same two names and are different
        keys.

        ``confdelsetcols`` (Postgres 15) is read through ``to_jsonb`` so an older server, which
        has no such column, reads as not knowing it rather than failing the query.

        Uncached, for the same reason as :meth:`unique_indexes` — once per relation at startup.
        """

        schema = self.__normalize_schema(schema)
        await self.require_relation(schema=schema, relation=relation)

        stmt = sql.SQL(
            """
            SELECT c.conname AS name,
                   c.confdeltype::text AS on_delete,
                   c.condeferred AS initially_deferred,
                   to_jsonb(c) ? 'confdelsetcols' AS knows_set_columns,
                   ARRAY(
                     SELECT a.attname
                     FROM jsonb_array_elements_text(
                       CASE jsonb_typeof(to_jsonb(c) -> 'confdelsetcols')
                         WHEN 'array' THEN to_jsonb(c) -> 'confdelsetcols'
                         ELSE '[]'::jsonb
                       END
                     ) WITH ORDINALITY AS u(attnum, ord)
                     JOIN pg_attribute a
                       ON a.attrelid = c.conrelid AND a.attnum = u.attnum::int2
                     ORDER BY u.ord
                   ) AS set_null_columns,
                   rn.nspname AS referenced_schema,
                   rt.relname AS referenced_relation,
                   ARRAY(
                     SELECT a.attname
                     FROM unnest(c.conkey) WITH ORDINALITY AS u(attnum, ord)
                     JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = u.attnum
                     ORDER BY u.ord
                   ) AS columns,
                   ARRAY(
                     SELECT a.attname
                     FROM unnest(c.confkey) WITH ORDINALITY AS u(attnum, ord)
                     JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = u.attnum
                     ORDER BY u.ord
                   ) AS referenced_columns
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_class rt ON rt.oid = c.confrelid
            JOIN pg_namespace rn ON rn.oid = rt.relnamespace
            WHERE c.contype = 'f'
              AND n.nspname = {schema}
              AND t.relname = {relation}
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        return tuple(
            ForeignKeyInfo(
                name=str(row.get("name")),
                columns=tuple(
                    (str(column), str(target))
                    for column, target in zip(
                        row.get("columns") or [],  # pyright: ignore[reportUnknownArgumentType]
                        row.get("referenced_columns") or [],  # pyright: ignore[reportUnknownArgumentType]
                        strict=True,
                    )
                ),
                referenced=(str(row.get("referenced_schema")), str(row.get("referenced_relation"))),
                on_delete=str(row.get("on_delete")),
                set_null_columns=(
                    tuple(str(column) for column in row.get("set_null_columns") or [])  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
                    if row.get("knows_set_columns")
                    else None
                ),
                initially_deferred=bool(row.get("initially_deferred")),
            )
            for row in rows
        )

    # ....................... #

    async def extension_installed(self, *, name: str) -> bool:
        """Whether extension *name* is installed in this database.

        Asked separately from the constraint because the two failures want different fixes: a
        missing constraint is a migration that was not written, a missing extension is one that
        cannot be written until an administrator installs it.
        """

        stmt = sql.SQL("SELECT 1 FROM pg_extension WHERE extname = {name} LIMIT 1").format(
            name=sql.Placeholder()
        )

        rows = await self.client.fetch_all(stmt, [name], row_factory="dict", commit=False)

        return bool(rows)

    # ....................... #

    async def constraint_exists_for_columns(
        self,
        *,
        schema: str | None,
        relation: str,
        columns: tuple[str, ...],
    ) -> bool:
        """Return whether a non-partial, column-only UNIQUE or PRIMARY KEY matches *columns*."""

        if not columns:
            return False

        schema = self.__normalize_schema(schema)
        sets = await self._load_unique_index_columns(schema=schema, relation=relation)

        return columns in sets

    # ....................... #

    async def _fetch_covering_triggers(
        self,
        schema: str,
        relation: str,
        *,
        tgtype: int,
        every_column: bool = False,
    ) -> frozenset[str]:
        """Return the enabled triggers matching *tgtype* that fire for every row written through
        *relation*.

        A trigger matches when its ``tgtype`` has every bit of *tgtype*. It is enabled when it
        fires under the default ``session_replication_role``: ``tgenabled`` ``O`` or ``A``, not
        disabled (``D``) or replica-only (``R``).

        A partitioned relation runs its row triggers as clones on each leaf partition, where each
        clone can be disabled on its own. So with partitions, the relation's own statement-level
        triggers count, and the leaves' row-level ones only when every leaf has one. Without
        partitions, the relation's own triggers count. With *every_column*, an ``UPDATE OF``
        trigger, which fires only when one of its columns is named, does not count.
        """

        await self.require_relation(schema=schema, relation=relation)

        stmt = sql.SQL(
            """
            WITH rel AS (
                SELECT c.oid
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = {schema}
                  AND c.relname = {relation}
            ),
            members AS (
                SELECT rel.oid AS relid, true AS own FROM rel
                UNION ALL
                SELECT p.relid, false
                FROM rel, pg_partition_tree(rel.oid) p
                WHERE p.isleaf AND p.relid <> rel.oid
            )
            SELECT m.relid::bigint AS relid, m.own, t.tgname AS trigger_name, t.tgtype
            FROM members m
            LEFT JOIN pg_trigger t
              ON t.tgrelid = m.relid
             AND NOT t.tgisinternal
             AND t.tgenabled IN ('O', 'A')
             AND (t.tgtype & {tgtype}) = {tgtype}
             AND ({every} OR cardinality(t.tgattr::int2[]) = 0)
            """
        ).format(
            schema=sql.Placeholder(),
            relation=sql.Placeholder(),
            tgtype=sql.Literal(tgtype),
            every=sql.Literal(not every_column),
        )

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        own: dict[str, int] = {}
        leaves: dict[int, dict[str, int]] = {}

        for r in rows:
            bucket = own if r["own"] else leaves.setdefault(int(r["relid"]), {})

            if r["trigger_name"] is not None:
                bucket[str(r["trigger_name"])] = int(r["tgtype"])

        if not leaves:
            return frozenset(own)

        # tgtype bit 1 is TRIGGER_TYPE_ROW (pg_trigger.h).
        names = {name for name, ty in own.items() if not ty & 1}
        leaf_rows = [{name for name, ty in bucket.items() if ty & 1} for bucket in leaves.values()]

        if all(leaf_rows):
            names.update(*leaf_rows)

        return frozenset(names)

    # ....................... #

    async def _fetch_relation_update_triggers_uncached(
        self,
        schema: str,
        relation: str,
        key: CacheKey,
    ) -> PostgresRelationTriggers:
        # tgtype bits 1, 2 and 16 are TRIGGER_TYPE_ROW, _BEFORE and _UPDATE (pg_trigger.h).
        names = await self._fetch_covering_triggers(schema, relation, tgtype=1 | 2 | 16)

        self.__trigger_lane.store(key, names)

        return names

    # ....................... #

    async def get_relation_update_triggers(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> PostgresRelationTriggers:
        """Return the enabled ``BEFORE UPDATE … FOR EACH ROW`` triggers on *relation*.

        Only such a trigger can change the row being written, as a revision bump does: a
        statement-level or ``AFTER`` trigger's returned row is ignored. On a partitioned
        relation, the names come back only when every leaf partition has one.
        """

        schema = self.__normalize_schema(schema)
        key = self._rel_key(schema, relation)

        return await self.__coalesce.coalesce(
            inflight_key=("pg_rel_triggers", *key),
            cache_key=key,
            lane=self.__trigger_lane,
            factory=lambda: self._fetch_relation_update_triggers_uncached(
                schema,
                relation,
                key,
            ),
        )

    # ....................... #

    async def revision_triggers(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> frozenset[str]:
        """:meth:`get_relation_update_triggers` without an ``UPDATE OF`` trigger: those that run
        on every update, as a revision bump must. A ``WHEN`` condition still counts, since a
        trigger that skips an update changing nothing is a sound bump.

        Uncached, for the same reason as :meth:`unique_indexes` — once per relation at startup.
        """

        schema = self.__normalize_schema(schema)

        # tgtype bits 1, 2 and 16 are TRIGGER_TYPE_ROW, _BEFORE and _UPDATE (pg_trigger.h).
        return await self._fetch_covering_triggers(
            schema, relation, tgtype=1 | 2 | 16, every_column=True
        )

    # ....................... #

    async def insert_triggers(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> frozenset[str]:
        """Return the enabled triggers that fire on every INSERT into *relation*.

        Any timing and level counts: an ``AFTER … FOR EACH STATEMENT`` trigger with a transition
        table can write a row per inserted row as well as a row-level one can. On a partitioned
        relation, a partition's row triggers count only when every leaf partition has one.

        Uncached, for the same reason as :meth:`unique_indexes` — once per relation at startup.
        """

        schema = self.__normalize_schema(schema)

        # tgtype bit 4 is TRIGGER_TYPE_INSERT (pg_trigger.h).
        return await self._fetch_covering_triggers(schema, relation, tgtype=4)

    # ....................... #

    async def update_and_delete_row_triggers(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> frozenset[str]:
        """Return the enabled row-level triggers that fire on both UPDATE and DELETE of *relation*.

        Such a trigger can write each superseded row (``OLD``). A statement-level one sees rows
        only through a transition table, and a trigger with one fires on a single event. On a
        partitioned relation, the names come back only when every leaf partition has one.

        Uncached, for the same reason as :meth:`unique_indexes` — once per relation at startup.
        """

        schema = self.__normalize_schema(schema)

        # tgtype bits 1, 8 and 16 are TRIGGER_TYPE_ROW, _DELETE and _UPDATE (pg_trigger.h).
        return await self._fetch_covering_triggers(schema, relation, tgtype=1 | 8 | 16)

    # ....................... #

    async def triggers(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[TriggerInfo, ...]:
        """Every user trigger on *relation*, enabled or not, ordered by name.

        On a partition, a clone of its parent's row trigger is listed too, marked inherited: it
        fires on the partition, and its name is taken there. Uncached, like :meth:`indexes`: a
        schema diff reads it once per relation.
        """

        schema = self.__normalize_schema(schema)
        stmt = sql.SQL(
            """
            SELECT
              t.tgname AS name,
              t.tgenabled IN ('O', 'A') AS enabled,
              t.tgtype::int AS tgtype,
              fn.nspname AS function_schema,
              p.proname AS function_name,
              t.tgnargs AS nargs,
              t.tgargs AS arguments,
              t.tgnewtable AS new_table,
              cardinality(t.tgattr::int2[]) > 0 AS columns,
              t.tgqual IS NOT NULL AS conditional,
              t.tgparentid <> 0 AS inherited
            FROM pg_trigger t
            JOIN pg_class c ON c.oid = t.tgrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_proc p ON p.oid = t.tgfoid
            JOIN pg_namespace fn ON fn.oid = p.pronamespace
            WHERE n.nspname = {schema}
              AND c.relname = {relation}
              AND NOT t.tgisinternal
            ORDER BY t.tgname
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        rows = await self.client.fetch_all(
            stmt,
            [schema, relation],
            row_factory="dict",
            commit=False,
        )

        return tuple(
            TriggerInfo(
                name=str(row["name"]),
                enabled=bool(row["enabled"]),
                tgtype=int(row["tgtype"]),
                function=(str(row["function_schema"]), str(row["function_name"])),
                # tgargs holds each argument followed by a NUL byte.
                arguments=tuple(
                    arg.decode()
                    for arg in bytes(row["arguments"] or b"").split(b"\0")[: int(row["nargs"])]
                ),
                new_table=None if row["new_table"] is None else str(row["new_table"]),
                columns=bool(row["columns"]),
                conditional=bool(row["conditional"]),
                inherited=bool(row["inherited"]),
            )
            for row in rows
        )

    # ....................... #

    async def function_source(self, *, schema: str | None, name: str) -> tuple[str, bool] | None:
        """The body of the argument-less function ``schema.name``, as ``pg_proc.prosrc`` holds
        it, and whether it returns ``trigger``; ``None`` when there is none."""

        schema = self.__normalize_schema(schema)
        stmt = sql.SQL(
            """
            SELECT p.prosrc, p.prorettype = 'trigger'::regtype AS is_trigger
            FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = {schema}
              AND p.proname = {name}
              AND p.pronargs = 0
            """
        ).format(schema=sql.Placeholder(), name=sql.Placeholder())

        row = await self.client.fetch_one(stmt, [schema, name], row_factory="dict", commit=False)

        return None if row is None else (str(row["prosrc"]), bool(row["is_trigger"]))

    # ....................... #

    async def partition_revision_coverage(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> tuple[PartitionCoverage, ...]:
        """Each partition below *relation*, leaves and partitioned ones alike, ordered by schema
        and name: whether an enabled ``BEFORE UPDATE … FOR EACH ROW`` trigger free of a column
        list fires on it, and whether it defines such a trigger itself, column list or not; empty
        for a table without partitions.

        Uncached, like :meth:`indexes`.
        """

        schema = self.__normalize_schema(schema)
        stmt = sql.SQL(
            """
            WITH rel AS (
                SELECT c.oid
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = {schema}
                  AND c.relname = {relation}
            )
            SELECT
              ln.nspname AS schema,
              leaf.relname AS name,
              p.isleaf AS leaf,
              bump.found AS bumped,
              bump.own AS own
            FROM rel, pg_partition_tree(rel.oid) p
            JOIN pg_class leaf ON leaf.oid = p.relid
            JOIN pg_namespace ln ON ln.oid = leaf.relnamespace
            CROSS JOIN LATERAL (
              SELECT
                count(*) FILTER (WHERE cardinality(t.tgattr::int2[]) = 0) > 0 AS found,
                coalesce(bool_or(t.tgparentid = 0), false) AS own
              FROM pg_trigger t
              WHERE t.tgrelid = p.relid
                AND NOT t.tgisinternal
                AND t.tgenabled IN ('O', 'A')
                AND (t.tgtype & {tgtype}) = {tgtype}
            ) AS bump
            WHERE p.relid <> rel.oid
            ORDER BY ln.nspname, leaf.relname
            """
        ).format(
            schema=sql.Placeholder(),
            relation=sql.Placeholder(),
            # tgtype bits 1, 2 and 16 are TRIGGER_TYPE_ROW, _BEFORE and _UPDATE (pg_trigger.h).
            tgtype=sql.Literal(1 | 2 | 16),
        )

        rows = await self.client.fetch_all(
            stmt, [schema, relation], row_factory="dict", commit=False
        )

        return tuple(
            PartitionCoverage(
                schema=str(row["schema"]),
                name=str(row["name"]),
                leaf=bool(row["leaf"]),
                bumped=bool(row["bumped"]),
                own=bool(row["own"]),
            )
            for row in rows
        )

    # ....................... #

    @staticmethod
    def _index_def_stub(
        *,
        schema: str,
        index: str,
        indexdef: str,
    ) -> PostgresIndexInfo:
        return PostgresIndexInfo(
            schema=schema,
            name=index,
            amname="",
            engine="unknown",
            indexdef=indexdef,
            expr=None,
            columns=(),
            has_tsvector_col=False,
        )

    # ....................... #

    async def _fetch_index_def_uncached(
        self,
        schema: str,
        index: str,
        key: CacheKey,
    ) -> str:
        stmt = sql.SQL(
            """
            SELECT pg_get_indexdef(c.oid) AS indexdef
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = {schema}
              AND c.relname = {idx}
            LIMIT 1
            """
        ).format(schema=sql.Placeholder(), idx=sql.Placeholder())

        row = await self.client.fetch_one(stmt, [schema, index], row_factory="dict")

        if row is None or not row.get("indexdef"):
            raise exc.internal(f"Cannot load indexdef for index: {schema}.{index}")

        indexdef = str(row["indexdef"])
        existing = self.__index_lane.lookup(key)

        if existing is not None and existing.amname:
            self.__index_lane.store(
                key,
                attrs.evolve(
                    inst=existing,
                    indexdef=indexdef,
                ),
            )

        else:
            self.__index_lane.store(
                key,
                self._index_def_stub(
                    schema=schema,
                    index=index,
                    indexdef=indexdef,
                ),
            )

        return indexdef

    # ....................... #

    async def get_index_def(self, *, index: str, schema: str | None = None) -> str:
        """Return the raw ``CREATE INDEX`` definition for an index.

        :param index: Index name.
        :param schema: Schema name (defaults to ``"public"`` when ``None``).
        :returns: The full index definition string.
        :raises exc.internal: If the index does not exist.
        """

        schema = self.__normalize_schema(schema)
        key = self._idx_key(schema, index)

        hit = self.__index_lane.lookup(key)

        if hit is not None:
            return hit.indexdef

        return await self.__inflight.run(
            ("pg_idxdef", *key),
            lambda: self._fetch_index_def_uncached(schema, index, key),
        )

    # ....................... #

    async def _fetch_index_info_uncached(
        self,
        schema: str,
        index: str,
        key: CacheKey,
    ) -> PostgresIndexInfo:
        stmt = sql.SQL(
            """
            SELECT
                am.amname AS amname,
                pg_get_indexdef(i.oid) AS indexdef,
                pg_get_expr(ix.indexprs, ix.indrelid) AS expr,
                array_remove(array_agg(a.attname ORDER BY k.ord), NULL) AS cols,
                COALESCE(bool_or(t.typname = 'tsvector'), false) AS has_tsvector_col
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_namespace in_ ON in_.oid = i.relnamespace
            JOIN pg_am am ON am.oid = i.relam

            LEFT JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
            LEFT JOIN pg_attribute a ON a.attrelid = ix.indrelid AND a.attnum = k.attnum
            LEFT JOIN pg_type t ON t.oid = a.atttypid

            WHERE in_.nspname = {schema}
                AND i.relname = {idx}
            GROUP BY am.amname, i.oid, ix.indexprs, ix.indrelid
            LIMIT 1
            """
        ).format(schema=sql.Placeholder(), idx=sql.Placeholder())

        row = await self.client.fetch_one(
            stmt,
            [schema, index],
            row_factory="dict",
            commit=False,
        )

        if row is None:
            raise exc.internal(f"Index not found: {schema}.{index}")

        amname = str(row.get("amname") or "")
        indexdef = str(row.get("indexdef") or "")
        expr = row.get("expr")
        expr_s = str(expr).strip() if expr is not None else None

        cols_raw: list[Any] = row.get("cols") or []
        columns = (
            tuple(str(x) for x in cols_raw)
            if isinstance(  # pyright: ignore[reportUnnecessaryIsInstance]
                cols_raw, (list, tuple)
            )
            else ()
        )

        has_tsvector_col = bool(row.get("has_tsvector_col") or False)

        if expr_s is None and (maybe := extract_index_expr_from_indexdef(indexdef)):
            expr_s = maybe

        engine: PostgresIndexEngine = "unknown"

        if amname == "pgroonga":
            engine = "pgroonga"

        # FTS when a tsvector column is indexed, or the expression is a
        # to_tsvector(...) call -- not a bare "tsvector" substring match,
        # which misfires on plain GIN indexes that merely mention the word.
        elif amname == "gin" and (has_tsvector_col or index_expr_uses_to_tsvector(expr_s)):
            engine = "fts"

        info = PostgresIndexInfo(
            schema=schema,
            name=index,
            amname=amname,
            engine=engine,
            indexdef=indexdef,
            expr=expr_s,
            columns=columns,
            has_tsvector_col=has_tsvector_col,
        )

        self.__index_lane.store(key, info)

        return info

    # ....................... #

    async def get_index_info(
        self,
        *,
        index: str,
        schema: str | None = None,
    ) -> PostgresIndexInfo:
        """Return full :class:`PostgresIndexInfo` for an index, classifying its engine.

        :param index: Index name.
        :param schema: Schema name (defaults to ``"public"`` when ``None``).
        :returns: Index metadata with classified engine.
        :raises exc.internal: If the index does not exist.
        """

        schema = self.__normalize_schema(schema)
        key = self._idx_key(schema, index)
        hit = self.__index_lane.lookup(key)

        if hit is not None and hit.amname:
            return hit

        return await self.__inflight.run(
            ("pg_idxinfo", *key),
            lambda: self._fetch_index_info_uncached(schema, index, key),
        )

    # ....................... #

    async def _fetch_relation_row_estimate_uncached(
        self,
        schema: str,
        relation: str,
        key: CacheKey,
    ) -> int:
        stmt = sql.SQL(
            """
            SELECT COALESCE(
                NULLIF(c.reltuples, -1)::bigint,
                s.n_live_tup,
                0
            ) AS estimate
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_stat_user_tables s
                ON s.relid = c.oid
            WHERE n.nspname = {schema}
                AND c.relname = {relation}
            LIMIT 1
            """
        ).format(schema=sql.Placeholder(), relation=sql.Placeholder())

        val = await self.client.fetch_value(stmt, [schema, relation], default=0)
        estimate = max(int(val or 0), 0)
        self.__row_estimate_lane.store(key, estimate)

        return estimate

    # ....................... #

    async def estimate_relation_rows(
        self,
        *,
        schema: str | None,
        relation: str,
    ) -> int:
        """Return an approximate live row count for a relation (cached).

        Uses ``pg_class.reltuples`` when available, otherwise ``pg_stat_user_tables.n_live_tup``.
        """

        schema = self.__normalize_schema(schema)
        key = self._rel_key(schema, relation)
        hit = self.__row_estimate_lane.lookup(key)

        if hit is not None:
            return hit

        return await self.__inflight.run(
            ("pg_row_est", *key),
            lambda: self._fetch_relation_row_estimate_uncached(schema, relation, key),
        )

    # ....................... #

    @staticmethod
    def _where_cache_fingerprint(
        where_sql: sql.Composable,
        params: Sequence[Any],
    ) -> str:
        raw = f"{where_sql!s}:{params!r}"
        return hashlib.sha256(raw.encode()).hexdigest()[:24]

    # ....................... #

    @staticmethod
    def _plan_rows_from_explain_payload(payload: Any) -> int | None:
        if not isinstance(payload, list) or not payload:
            return None

        payload = cast(list[Any], payload)  # type: ignore[redundant-cast]
        root = payload[0]

        if not isinstance(root, dict):
            return None

        root = cast(JsonDict, root)
        plan = root.get("Plan")

        if not isinstance(plan, dict):
            return None

        plan = cast(JsonDict, plan)
        rows = plan.get("Plan Rows")

        if rows is None:
            return None

        try:
            return max(int(rows), 0)
        except (TypeError, ValueError):
            return None

    # ....................... #

    async def _fetch_filtered_row_estimate_uncached(
        self,
        *,
        schema: str,
        relation: str,
        where_sql: sql.Composable,
        params: Sequence[Any],
        cache_key: CacheKey,
        alias: str | None = None,
    ) -> int:
        rel_ident = sql.Identifier(schema, relation)
        stmt = sql.SQL(
            "EXPLAIN (FORMAT JSON) SELECT 1 FROM {} {} WHERE {}",
        ).format(rel_ident, sql.Identifier(alias) if alias else sql.SQL(""), where_sql)

        raw = await self.client.fetch_value(stmt, list(params), default=None)
        estimate: int | None = None

        if raw is not None:
            if isinstance(raw, str):
                try:
                    payload = json.loads(raw)
                except json.JSONDecodeError:
                    payload = None
            else:
                payload = raw

            estimate = self._plan_rows_from_explain_payload(payload)

        if estimate is None:
            estimate = await self._fetch_relation_row_estimate_uncached(
                schema,
                relation,
                self._rel_key(schema, relation),
            )

        self.__filtered_row_estimate_lane.store(cache_key, estimate)
        return estimate

    # ....................... #

    async def estimate_filtered_rows(
        self,
        *,
        schema: str | None,
        relation: str,
        where_sql: sql.Composable,
        params: Sequence[Any],
        alias: str | None = None,
    ) -> int:
        """Approximate rows matching ``where_sql`` via ``EXPLAIN (FORMAT JSON)``.

        Falls back to :meth:`estimate_relation_rows` when the planner returns no row estimate.

        :param alias: Table alias ``where_sql`` qualifies its columns with, if any.
        """

        schema = self.__normalize_schema(schema)
        fp = self._where_cache_fingerprint(where_sql, params)
        key: CacheKey = (self._partition(), schema, f"{relation}:{fp}")
        hit = self.__filtered_row_estimate_lane.lookup(key)

        if hit is not None:
            return hit

        return await self.__inflight.run(
            ("pg_filt_est", *key),
            lambda: self._fetch_filtered_row_estimate_uncached(
                schema=schema,
                relation=relation,
                where_sql=where_sql,
                params=params,
                cache_key=key,
                alias=alias,
            ),
        )

    # ....................... #

    def invalidate_relation(self, *, schema: str | None, relation: str) -> None:
        """Evict cached relation kind and column types for a specific relation."""

        schema = self.__normalize_schema(schema)
        rk = self._rel_key(schema, relation)

        self.__relation_lane.invalidate(rk)
        self.__column_lane.invalidate(rk)
        self.__trigger_lane.invalidate(rk)
        self.__pk_lane.invalidate(rk)
        self.__unique_sets_lane.invalidate(rk)
        self.__row_estimate_lane.invalidate(rk)
        self.__filtered_row_estimate_lane.clear()

    # ....................... #

    def invalidate_index(self, *, schema: str | None, index: str) -> None:
        """Evict cached index info and definition for a specific index."""

        schema = self.__normalize_schema(schema)

        self.__index_lane.invalidate(self._idx_key(schema, index))

    # ....................... #

    def clear(self) -> None:
        """Clear all introspection caches."""

        self.__relation_lane.clear()
        self.__column_lane.clear()
        self.__trigger_lane.clear()
        self.__pk_lane.clear()
        self.__unique_sets_lane.clear()
        self.__index_lane.clear()
        self.__row_estimate_lane.clear()
        self.__filtered_row_estimate_lane.clear()
        self.__inflight.clear()
        self.__coalesce.clear_inflight()
