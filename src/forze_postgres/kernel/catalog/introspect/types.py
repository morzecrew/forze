"""Postgres introspection data types and caches."""

from __future__ import annotations

from typing import Literal, final

import attrs

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresType:
    """Normalized description of a single Postgres column type."""

    base: str
    """Canonical short type name (e.g. ``"int4"``, ``"timestamptz"``)."""

    is_array: bool
    """Whether the column is an array of :attr:`base`."""

    not_null: bool
    """Whether the column carries a ``NOT NULL`` constraint."""

    formatted: str = ""
    """``format_type()`` as the catalog spells it, modifier included (``character
    varying(36)``), which :attr:`base` normalizes away for some types. Empty when the type was
    not read from a catalog."""


# ....................... #

PostgresColumnTypes = dict[str, PostgresType]
"""Column name to :class:`PostgresType` mapping for one relation."""

PostgresColumnCache = dict[tuple[str, str, str], PostgresColumnTypes]
"""Cache keyed by ``(partition, schema, relation)`` holding column type maps."""

PostgresRelationTriggers = frozenset[str]
"""User-visible ``BEFORE UPDATE … FOR EACH ROW`` trigger names on a relation."""

PostgresTriggerCache = dict[tuple[str, str, str], PostgresRelationTriggers]
"""Cache keyed by ``(partition, schema, relation)`` holding BEFORE UPDATE row trigger names."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresIndexInfo:
    """Metadata for a single Postgres index obtained from system catalogs."""

    schema: str
    """Schema where the index resides."""

    name: str
    """Index name."""

    amname: str
    """Access method name (e.g. ``"btree"``, ``"gin"``, ``"pgroonga"``)."""

    engine: PostgresIndexEngine
    """Classified search engine derived from the access method and definition."""

    indexdef: str
    """Full ``CREATE INDEX`` definition returned by ``pg_get_indexdef``."""

    expr: str | None = attrs.field(default=None)
    """Expression extracted from the index definition, if any."""

    columns: tuple[str, ...] = attrs.field(factory=tuple)
    """Tuple of indexed column names (empty for expression-only indexes)."""

    has_tsvector_col: bool = attrs.field(default=False)
    """Whether at least one indexed column has type ``tsvector``."""


# ....................... #

PostgresIndexEngine = Literal["pgroonga", "fts", "unknown"]
"""Classified search engine for an index."""

PostgresIndexCache = dict[tuple[str, str, str], PostgresIndexInfo]
"""Cache keyed by ``(partition, schema, index)`` holding index metadata."""

PostgresIndexDefCache = dict[tuple[str, str, str], str]
"""Cache keyed by ``(partition, schema, index)`` holding raw index definitions."""

# ....................... #

PostgresRelationKind = Literal["table", "view", "materialized_view", "partitioned_table", "other"]
"""Kind of a Postgres relation (table, view, etc.)."""

PostgresRelationCache = dict[tuple[str, str, str], PostgresRelationKind]
"""Cache keyed by ``(partition, schema, relation)`` holding relation kinds."""

PostgresPrimaryKeyCache = dict[tuple[str, str, str], tuple[str, ...]]
"""Cache keyed by ``(partition, schema, relation)`` holding primary-key column names."""

PostgresUniqueColumnSetsCache = dict[tuple[str, str, str], tuple[tuple[str, ...], ...]]
"""Cache keyed by ``(partition, schema, relation)`` holding UNIQUE/PK column sets."""


@attrs.define(slots=True, frozen=True, kw_only=True)
class UniqueIndexInfo:
    """One live UNIQUE index, described in the terms a storage guarantee is checked against.

    Only what the guarantee validation needs, and deliberately not a general index model: the
    key columns (never the ``INCLUDE`` payload, which does not participate in uniqueness), the
    predicate as Postgres deparses it, and whether nulls compare equal.
    """

    columns: frozenset[str]
    """The index's **key** columns, as a set — order does not change which tuples are unique."""

    predicate: str | None
    """``pg_get_expr(indpred, …)`` for a partial index, ``None`` for a full one."""

    nulls_not_distinct: bool
    """Whether the index was built ``NULLS NOT DISTINCT`` — i.e. two nulls conflict."""

    initially_deferred: bool = False
    """Whether the constraint the index backs is ``DEFERRABLE INITIALLY DEFERRED`` — checked at
    commit rather than per statement. ``False`` for a bare index, which cannot be deferred, and
    for ``DEFERRABLE INITIALLY IMMEDIATE``, which checks per statement unless a transaction
    asks otherwise."""

    name: str = ""
    """The index's name, for the warning about an index no guarantee declares."""

    primary: bool = False
    """Whether the index backs the primary key, which no guarantee needs to declare."""


@attrs.define(slots=True, frozen=True, kw_only=True)
class TriggerInfo:
    """One user trigger defined on a relation, in the terms a declared trigger is matched
    against."""

    name: str
    """The trigger's name, unquoted, as the catalog holds it."""

    enabled: bool
    """Whether it fires in the default session replication role (``tgenabled`` ``O`` or
    ``A``)."""

    tgtype: int
    """``pg_trigger.tgtype``: the row, timing and event bits."""

    function: tuple[str, str]
    """The trigger function's ``(schema, name)``."""

    arguments: tuple[str, ...]
    """The arguments it passes the function, as text."""

    new_table: str | None
    """The name its ``REFERENCING NEW TABLE`` clause gives, ``None`` without one."""

    columns: bool = False
    """Whether it fires only on an ``UPDATE OF`` its columns."""

    conditional: bool = False
    """Whether a ``WHEN`` condition decides if it fires."""

    inherited: bool = False
    """Whether it is a partition's clone of its parent's trigger, changed only on the parent."""


@attrs.define(slots=True, frozen=True, kw_only=True)
class PartitionCoverage:
    """One partition below a partitioned table, and what keeps its revision on update."""

    schema: str
    """The partition's schema."""

    name: str
    """The partition's name."""

    leaf: bool
    """Whether it holds rows itself, rather than being partitioned in turn."""

    bumped: bool
    """Whether an enabled ``BEFORE UPDATE … FOR EACH ROW`` trigger with no column list fires
    on it, its own or a clone of its parent's."""

    own: bool
    """Whether it defines an enabled ``BEFORE UPDATE … FOR EACH ROW`` trigger itself, not as a
    clone, with a column list or not: one that a trigger on the table above would run beside."""


@attrs.define(slots=True, frozen=True, kw_only=True)
class IndexShapeInfo:
    """One index on a relation, valid or not, in the terms a declared index shape is matched
    against.

    Unlike :class:`UniqueIndexInfo`, it lists every index, failed builds included, because a
    schema diff has to find an invalid one to rebuild it and a retired one to drop it.
    """

    name: str
    """The index's own name, unqualified and unquoted, as the catalog holds it."""

    schema: str
    """The schema the index lives in, which is always its table's."""

    keys: tuple[str, ...]
    """Each key column or expression, as ``pg_get_indexdef(index, n, true)`` deparses it."""

    descending: tuple[bool, ...]
    """Per key, whether it sorts ``DESC`` (``indoption`` bit 0)."""

    nulls_first: tuple[bool, ...]
    """Per key, whether nulls sort first (``indoption`` bit 1)."""

    included: int
    """How many ``INCLUDE`` columns follow the keys."""

    method: str
    """The access method (``btree``, ``gin``, …)."""

    unique: bool
    """Whether the index is ``UNIQUE``."""

    primary: bool
    """Whether the index backs the primary key."""

    nulls_not_distinct: bool
    """Whether a unique index was built ``NULLS NOT DISTINCT``."""

    predicate: str | None
    """``pg_get_expr(indpred, …)`` for a partial index, ``None`` for a full one."""

    valid: bool
    """``indisvalid``: ``False`` for a failed or still-running ``CONCURRENTLY`` build."""

    backs_constraint: bool
    """Whether any ``pg_constraint`` row names the index in ``conindid``: a unique or primary
    key constraint on its table, an exclusion constraint, or a foreign key elsewhere that
    references it."""

    owns_constraint: bool = False
    """Whether a unique, primary-key or exclusion constraint *on the index's own table* is built
    on it, so ``ALTER TABLE … DROP CONSTRAINT <index name>`` is what removes it."""

    referenced_by_foreign_key: bool = False
    """Whether a foreign key, in another table or this one, references the index, so it cannot
    be dropped until that key is."""

    default_opclasses: bool
    """Whether every key uses its type's default operator class."""

    default_collations: bool
    """Whether every column key sorts under its column's own collation, with no ``COLLATE``.

    ``pg_get_indexdef`` leaves a key's collation out when asked for one column, so it is read
    from ``indcollation`` instead."""

    immediate: bool
    """``indimmediate``: ``False`` for the index of a ``DEFERRABLE`` constraint, ``INITIALLY
    IMMEDIATE`` included. ``ON CONFLICT`` never takes such an index as its arbiter."""


@attrs.define(slots=True, frozen=True, kw_only=True)
class ExclusionConstraintInfo:
    """One live EXCLUDE constraint, described in the terms a non-overlap guarantee is checked
    against.

    Postgres deparses the whole constraint rather than handing back its elements separately, so
    what travels here is the definition text plus the columns the catalog does name. The
    definition is what the bounds check reads: a range expression carries its convention as a
    literal argument, and nothing else in the catalog records it.

    No validity flag, unlike :class:`UniqueIndexInfo`: Postgres refuses ``NOT VALID`` on an
    EXCLUDE constraint ("EXCLUDE constraints cannot be marked NOT VALID") and has no concurrent
    build for one, so ``convalidated`` is true for every row this can return. A check on it
    would be a branch nothing can reach.
    """

    name: str
    """The constraint's name, for the refusal message."""

    columns: frozenset[str]
    """The plain columns the constraint references — its expression operands are not here."""

    definition: str
    """``pg_get_constraintdef``: the whole ``EXCLUDE USING … (… WITH …)`` text."""

    initially_deferred: bool = False
    """Whether the constraint is ``DEFERRABLE INITIALLY DEFERRED`` (``condeferred``) — read from
    the catalog, never from :attr:`definition`, which only renders it."""


@attrs.define(slots=True, frozen=True, kw_only=True)
class ForeignKeyInfo:
    """One FOREIGN KEY constraint, described in the terms a declared reference is checked
    against."""

    name: str
    """The constraint's name, for the messages."""

    columns: tuple[tuple[str, str], ...]
    """Each referencing column paired with the column it references, in key order."""

    referenced: tuple[str, str]
    """The referenced relation, ``(schema, name)``."""

    on_delete: str
    """``confdeltype``: ``a`` no action, ``r`` restrict, ``c`` cascade, ``n`` set null, ``d`` set
    default."""

    set_null_columns: tuple[str, ...] | None = ()
    """The columns ``ON DELETE SET NULL (…)`` clears (``confdelsetcols``); empty for every
    column of the key. ``None`` on a server older than Postgres 15, which has no column list."""

    initially_deferred: bool = False
    """Whether the constraint is ``DEFERRABLE INITIALLY DEFERRED``, so a ``NO ACTION`` check
    waits for commit."""
