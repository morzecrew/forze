"""Compare Pydantic document shapes to Postgres relation columns (startup validation)."""

import re
from collections.abc import Mapping, Sequence
from typing import Final

import attrs
from pydantic import BaseModel

from forze.application.contracts.document import DocumentIndex
from forze.application.contracts.guarantees import (
    GuaranteeMoment,
    NonOverlapping,
    Reference,
    StorageGuarantees,
    UniqueTogether,
)
from forze.application.contracts.querying import (
    QueryFilterExpression,
    collect_filter_field_roots,
)
from forze.application.contracts.querying.internal.nodes import QueryAnd, QueryField
from forze.application.contracts.querying.internal.parse import QueryFilterExpressionParser
from forze.application.contracts.tenancy import TENANT_ID_FIELD
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.serialization import stored_field_names_for
from forze.domain.constants import ID_FIELD
from forze.domain.models import DocumentHistory
from forze_postgres.kernel._logger import logger
from forze_postgres.kernel.catalog.introspect import (
    ForeignKeyInfo,
    PostgresIntrospector,
    PostgresType,
    UniqueIndexInfo,
)
from forze_postgres.kernel.gateways.types import PostgresBookkeepingStrategy
from forze_postgres.kernel.sql.conflict_target import resolve_write_conflict_target

from .validate_schema_types import (
    validate_field_nullability,
    validate_field_type_compatibility,
)

# ----------------------- #


def _write_field_names_union(
    domain: type[BaseModel],
    create: type[BaseModel],
    update: type[BaseModel] | None,
) -> frozenset[str]:
    names = stored_field_names_for(domain, include_computed=False) | stored_field_names_for(
        create,
        include_computed=False,
    )

    if update is not None:
        names |= stored_field_names_for(update, include_computed=False)

    return frozenset(names)


@attrs.define(slots=True, frozen=True, kw_only=True)
class PostgresDocumentSchemaSpec:
    """Describe one document's read/write (and optional history) relations for schema checks."""

    name: str
    """Document route name (for error messages)."""

    read_model: type[BaseModel]
    """Read model deserialized from the read relation."""

    read_relation: tuple[str, str]
    """Read relation ``(schema, name)``."""

    read_omit_fields: frozenset[str] = frozenset()
    """Read model field names that are not stored on the read relation (computed, etc.)."""

    derived_read_fields: frozenset[str] = frozenset()
    """Read model field names the read relation produces (see
    :attr:`DocumentSpec.derived_read_fields`); required on the read relation, never expected
    on the write relation."""

    tenant_aware: bool = False
    """When ``True``, the write relation must expose :data:`~forze.application.contracts.tenancy.TENANT_ID_FIELD`."""

    write_domain_model: type[BaseModel] | None = None
    """Domain document model (persisted row shape)."""

    write_create_model: type[BaseModel] | None = None
    """Create command model."""

    write_update_model: type[BaseModel] | None = None
    """Update command model, if any."""

    write_relation: tuple[str, str] | None = None
    """Write table ``(schema, name)``."""

    write_omit_fields: frozenset[str] = frozenset()
    """Write-side field names not mapped to columns (rare escape hatch)."""

    history_enabled: bool = False
    """When ``True``, validate the history relation if :attr:`history_relation` is set."""

    history_relation: tuple[str, str] | None = None
    """History table ``(schema, name)``."""

    history_omit_fields: frozenset[str] = frozenset()
    """History row field names omitted from the physical table."""

    materialized: frozenset[str] = frozenset()
    """``@computed_field`` names persisted as real columns on the read/write relations
    (see :attr:`DocumentSpec.materialized`); required to exist so a missing column
    fails at startup rather than on the first write."""

    bookkeeping_strategy: PostgresBookkeepingStrategy | None = None
    """Bookkeeping strategy for the write relation; ``None`` when read-only."""

    conflict_target: tuple[str, ...] | None = None
    """Optional ``ON CONFLICT`` columns for ensure/upsert; ``None`` infers PRIMARY KEY."""

    guarantees: StorageGuarantees = ()
    """What the spec requires the store to enforce (see :attr:`DocumentSpec.guarantees`).

    Validated against the live catalog: reconciliation at wiring says Postgres *can* keep
    these, and this says whether the deployment's migration actually did."""

    warn_undeclared: bool = True
    """Whether a unique index, EXCLUDE constraint or cascading foreign key on the write relation
    that no guarantee declares is reported. Off for a spec the framework owns: the application
    can declare nothing on it, so the warning would be one it cannot act on. A unique index over
    part of a declared unique key is reported either way: it refuses rows the spec allows."""

    bound_relations: Mapping[str, tuple[str, str]] = attrs.field(factory=dict)
    """The relation of each document the same module binds, by route name: where a declared
    :class:`~forze.application.contracts.guarantees.Reference` must point its foreign key, and
    which spec an undeclared one points at."""

    sealed_fields: frozenset[str] = frozenset()
    """Write fields stored as ciphertext (see :attr:`FieldEncryption.sealed
    <forze.application.contracts.crypto.FieldEncryption.sealed>`), whose column holds base64
    text whatever the field's type."""

    required_indexes: tuple[DocumentIndex, ...] = ()
    """Indexes the spec relies on that are not guarantees (see
    :attr:`DocumentSpec.required_indexes
    <forze.application.contracts.document.DocumentSpec.required_indexes>`)."""

    columns_since: Mapping[str, str] = attrs.field(factory=dict)
    """The forze release that added each later column of a framework-owned table, so a refusal
    over a missing one names the release whose upgrade notes add it."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.history_enabled and self.history_relation is None:
            raise exc.internal(
                f"Document {self.name!r}: history_enabled requires history_relation.",
            )

        if self.write_relation is not None and (
            self.write_domain_model is None or self.write_create_model is None
        ):
            raise exc.internal(
                f"Document {self.name!r}: write_relation requires "
                "write_domain_model and write_create_model.",
            )


# ....................... #


async def _require_columns(
    introspector: PostgresIntrospector,
    *,
    schema: str,
    relation: str,
    required: frozenset[str],
    label: str,
    since: Mapping[str, str] | None = None,
) -> None:
    types = await introspector.get_column_types(schema=schema, relation=relation)

    if missing := required - frozenset(types.keys()):
        added = {column: since[column] for column in sorted(missing) if since and column in since}
        by_release: dict[str, list[str]] = {}

        for column, release in added.items():
            by_release.setdefault(release, []).append(column)

        releases = "".join(
            f" {', '.join(columns)} {'was' if len(columns) == 1 else 'were'} added in forze "
            f"{release}; see that release's upgrade notes."
            for release, columns in sorted(by_release.items())
        )

        raise exc.internal(
            f"Postgres schema validation failed for {label!r} ({schema}.{relation}): "
            f"missing columns {sorted(missing)}.{releases}",
            code="postgres_schema_validation_failed",
            details={
                "document": label,
                "schema": schema,
                "relation": relation,
                "missing": sorted(missing),
                **({"added_in": added} if added else {}),
            },
        )


# ....................... #


async def _validate_relation_models(
    introspector: PostgresIntrospector,
    *,
    schema: str,
    relation: str,
    models: Sequence[tuple[type[BaseModel], frozenset[str], str]],
    read: bool = False,
    sealed_fields: frozenset[str] = frozenset(),
) -> None:
    column_types = await introspector.get_column_types(schema=schema, relation=relation)
    # Postgres records NOT NULL on tables only: every column of a view or a materialized view
    # reads nullable, and neither takes a NOT NULL or CHECK constraint. Which view columns
    # cannot be null is known only to the view's parse tree (an outer join nulls a NOT NULL
    # base column), whose stored form is internal to each Postgres version. Only a read
    # relation is let off: a write or history relation that is a view keeps the rule, since
    # a write through it needs every required value.
    unchecked = read and await introspector.get_relation(schema=schema, relation=relation) in (
        "view",
        "materialized_view",
    )

    for model, omit_fields, label in models:
        validate_field_type_compatibility(
            model=model,
            column_types=column_types,
            omit_fields=omit_fields,
            label=label,
            sealed_fields=sealed_fields,
        )

        if unchecked:
            logger.debug(
                "Postgres schema validation for %r: %s.%s is a view, which records no NOT NULL; "
                "required fields are not checked against column nullability.",
                label,
                schema,
                relation,
            )
            continue

        validate_field_nullability(
            model=model,
            column_types=column_types,
            omit_fields=omit_fields,
            label=label,
        )


# ....................... #


async def _validate_tenant_column(
    introspector: PostgresIntrospector,
    *,
    schema: str,
    relation: str,
    label: str,
) -> None:
    types = await introspector.get_column_types(schema=schema, relation=relation)
    pg_t = types.get(TENANT_ID_FIELD)

    if pg_t is None:
        raise exc.internal(
            f"Postgres schema validation failed for {label!r}: "
            f"tenant-aware document requires column {TENANT_ID_FIELD!r}.",
            code="postgres_schema_validation_failed",
            details={"label": label, "schema": schema, "relation": relation},
        )

    if pg_t.base != "uuid" or pg_t.is_array:
        raise exc.internal(
            f"Postgres schema validation failed for {label!r}: "
            f"{TENANT_ID_FIELD!r} must be type uuid.",
            code="postgres_schema_validation_failed",
            details={
                "label": label,
                "actual_base": pg_t.base,
                "is_array": pg_t.is_array,
            },
        )

    if not pg_t.not_null:
        raise exc.internal(
            f"Postgres schema validation failed for {label!r}: "
            f"{TENANT_ID_FIELD!r} must be NOT NULL.",
            code="postgres_schema_validation_failed",
            details={"label": label},
        )


# ....................... #


def _warn_read_not_subset_of_write(
    *,
    spec: PostgresDocumentSchemaSpec,
    write_column_types: dict[str, PostgresType],
) -> None:
    if spec.write_relation is None:
        return

    if spec.read_relation == spec.write_relation:
        return

    read_fields = (
        stored_field_names_for(spec.read_model, include_computed=False) | spec.materialized
    ) - (spec.read_omit_fields | spec.derived_read_fields)

    if extra := read_fields - frozenset(write_column_types.keys()):
        logger.warning(
            "Postgres schema validation for document %r: read fields %s are not on "
            "write relation %s.%s (expected for views; declare them in derived_read_fields).",
            spec.name,
            sorted(extra),
            spec.write_relation[0],
            spec.write_relation[1],
        )


# ....................... #


def _warn_unused_tenant_column(
    *,
    spec: PostgresDocumentSchemaSpec,
    write_column_types: dict[str, PostgresType],
) -> None:
    if spec.tenant_aware or spec.write_relation is None:
        return

    if TENANT_ID_FIELD not in write_column_types:
        return

    # A model that maps the column stores the tenant as data — a session minted for one
    # tenant, a membership naming one — rather than leaving an isolation column unused.
    if spec.write_domain_model is not None and TENANT_ID_FIELD in stored_field_names_for(
        spec.write_domain_model, include_computed=False
    ):
        return

    schema, relation = spec.write_relation
    logger.warning(
        "Postgres schema validation for document %r: write relation %s.%s has "
        "column %r but tenant_aware=False — row-level isolation is disabled; "
        "confirm wiring or enable tenant_aware.",
        spec.name,
        schema,
        relation,
        TENANT_ID_FIELD,
    )


# ....................... #


async def _require_guarantee_mechanisms(
    introspector: PostgresIntrospector,
    spec: PostgresDocumentSchemaSpec,
) -> frozenset[str]:
    """Refuse a declared guarantee whose index is not in the database, naming the DDL.

    Returns the names of the indexes that keep the declared guarantees, so the undeclared-index
    warning can tell those from the rest.

    Reconciliation at wiring proved Postgres *can* keep these; this is the other half — whether
    this deployment's migration did. Never creates anything: an adapter that issued the DDL
    would take a lock on a production table nobody asked for, and would hide the missing
    migration until the next deployment.

    Three ways an index can carry the right columns and still not be the mechanism:

    * it is not partial where the guarantee is filtered, or its predicate does not mention the
      fields the filter selects on — the case that matters, because a predicate over the wrong
      column leaves exactly the rows the guarantee covers unconstrained;
    * it compares nulls the other way from the guarantee: an ordinary unique index over a
      nullable column lets two rows share a tuple holding a null, which a guarantee counting
      nulls as values refuses unless the index says ``NULLS NOT DISTINCT`` — and an index that
      says it refuses the pair a ``skip_null`` guarantee exempts. ``skip_null`` is therefore
      Postgres's default reading, kept by a plain index with no predicate at all;
    * it is not valid, ready or live — the state a failed concurrent build leaves;
    * its deferral disagrees with ``holds``: a ``DEFERRABLE INITIALLY DEFERRED`` constraint
      behind a guarantee that holds after every write lets the database accept writes the
      in-memory store refuses, and an immediate one behind a guarantee that holds at commit
      refuses a transaction the declaration lets through. Either way the two stores disagree,
      so the refusal names the deferral.

    What is still not checked is whether the predicate *means* the same as the filter: deciding
    that two boolean expressions agree is the database's job, not a startup check's. So the
    column-level comparison is a floor, not a proof, and the docs say so. The one predicate read
    structurally is the null exclusion behind an unfiltered ``skip_null``: it has a single right
    shape, so anything else is refused.
    """

    relation = spec.write_relation or spec.read_relation
    schema, table = relation

    guarantees = [g for g in spec.guarantees if isinstance(g, UniqueTogether)]
    matched: set[str] = set()

    if not guarantees:
        # Reconciliation refuses every other member today, so nothing else reaches here.
        return frozenset()

    indexes = await introspector.unique_indexes(schema=schema, relation=table)
    column_types = await introspector.get_column_types(schema=schema, relation=table)

    for guarantee in guarantees:
        columns = tuple(guarantee.fields)
        wanted = frozenset(columns)
        # A tenant-aware relation scopes every read and write by tenant, and the in-memory store
        # keeps one partition per tenant, so an index over the tenant column plus the fields, in
        # any order, keeps the guarantee as that store does. One over the fields alone still
        # counts: it is stricter. The printed DDL puts the tenant column first.
        scoped = (
            (TENANT_ID_FIELD, *columns)
            if spec.tenant_aware and TENANT_ID_FIELD not in wanted
            else columns
        )
        # A filter over a column the index does not mention cannot restrict the guarantee's
        # rows, so the predicate has to name every field the declaration selects on. The null
        # exemption adds nothing here: an ordinary unique index already never matches a tuple
        # holding a null, so on Postgres `skip_null` is how nulls compare, not a predicate.
        predicate_columns = (
            collect_filter_field_roots(guarantee.where) if guarantee.where else frozenset()
        )
        non_null = _forced_non_null(guarantee.where)

        nullable = sorted(
            column
            for column in columns
            if column in column_types
            and not column_types[column].not_null
            and column not in non_null
        )
        # Only a nullable column can produce the divergence: Postgres compares two nulls as
        # distinct, so an ordinary unique index admits a pair of rows the guarantee refuses.
        # Over NOT NULL columns — or columns the `where` already holds non-null in every row it
        # selects — the ordinary index is exactly the mechanism, and demanding NULLS NOT
        # DISTINCT there would refuse a correct migration.
        needs_nulls_not_distinct = bool(nullable) and not guarantee.skip_null
        at_commit = guarantee.holds == "commit"
        # Right in every respect but when it is checked, kept so the refusal can say that
        # rather than describe columns the operator will find are already indexed.
        deferral_mismatch = False

        for index in indexes:
            if index.columns not in (wanted, frozenset(scoped)):
                continue

            if predicate_columns:
                if not _names_every(index.predicate, predicate_columns):
                    continue

            # Unfiltered, the one restriction an index may add is dropping the rows the
            # exemption already lets through. Read structurally, not by name: a predicate that
            # merely mentions the field (`code = 'x'`, `code IS NULL`) leaves covered rows out.
            elif index.predicate is not None and not (
                guarantee.skip_null and _excludes_only_nulls(index.predicate, wanted, nullable)
            ):
                continue

            if needs_nulls_not_distinct and not index.nulls_not_distinct:
                continue

            # Grouping nulls refuses the pairs `skip_null` exempts, unless the predicate drops
            # every row that could hold one before the comparison is made.
            if (
                guarantee.skip_null
                and nullable
                and index.nulls_not_distinct
                and not frozenset(nullable) <= _null_exclusions(index.predicate)
            ):
                continue

            if index.initially_deferred != at_commit:
                deferral_mismatch = True
                continue

            matched.add(index.name)
            break

        else:
            ddl = _unique_ddl(
                schema=schema,
                table=table,
                columns=scoped,
                predicate_columns=predicate_columns,
                nulls_not_distinct=needs_nulls_not_distinct,
                holds=guarantee.holds,
            )

            raise exc.configuration(
                _deferral_refusal(
                    spec_name=str(spec.name),
                    relation=f"{schema}.{table}",
                    described=f"at most one row per ({', '.join(scoped)})",
                    holds=guarantee.holds,
                    ddl=ddl,
                )
                # A partial index behind a commit guarantee is not a deferral mismatch to fix:
                # there is no deferred form to recreate it as, which the other message says.
                if deferral_mismatch and ddl is not None
                else _guarantee_refusal(
                    spec_name=str(spec.name),
                    schema=schema,
                    table=table,
                    columns=scoped,
                    predicate_columns=predicate_columns,
                    nulls_not_distinct=needs_nulls_not_distinct,
                    nulls_distinct=guarantee.skip_null and bool(nullable),
                    nullable=nullable,
                    ddl=ddl,
                ),
                details={
                    "document": spec.name,
                    "relation": f"{schema}.{table}",
                    "columns": list(columns),
                },
            )

    return frozenset(matched)


# ....................... #


_LITERAL = re.compile(r"'(?:''|[^'])*'")
"""A single-quoted SQL string literal, doubled quotes included — stripped before identifiers are
matched, so a predicate comparing against ``'deleted'`` does not read as naming that column."""


def _predicate_names(predicate: str, column: str) -> bool:
    """Whether *predicate* references *column* as an identifier rather than as a substring.

    ``pg_get_expr`` hands back deparsed SQL and the only question asked of it is which columns it
    restricts on, so the match is on identifier boundaries after string literals are removed:
    ``deleted`` must not be satisfied by ``(deleted_at IS NULL)``, and must not be satisfied by
    ``(label <> 'deleted')`` either.

    Deliberately not a SQL lexer. What this decides is whether the predicate mentions the right
    column at all — a floor under an index restricted to the wrong rows, never a proof that it
    restricts to the right ones, since that is expression equivalence and the database's job. A
    lexer would buy exactness on quoted identifiers with unusual casing for a check that is
    approximate by construction.
    """

    bare = _LITERAL.sub("''", predicate)

    return re.search(rf"(?<![A-Za-z0-9_]){re.escape(column)}(?![A-Za-z0-9_])", bare) is not None


def _names_every(predicate: str | None, columns: frozenset[str] | Sequence[str]) -> bool:
    """Whether *predicate* exists and names each of *columns* — never for an empty set, since a
    predicate that has to name nothing is one that restricts rows nothing asked it to."""

    return (
        predicate is not None
        and bool(columns)
        and all(_predicate_names(predicate, column) for column in columns)
    )


_NULL_EXCLUSION = re.compile(
    r'^(?:"((?:[^"]|"")+)"|([A-Za-z_][A-Za-z0-9_$]*))\s+IS\s+NOT\s+NULL$', re.IGNORECASE
)
"""One deparsed ``<column> IS NOT NULL`` conjunct, the column bare or double-quoted."""


def _unwrap(text: str) -> str | None:
    """*text* without the parentheses wrapping all of it, or ``None`` when they do not balance."""

    text = text.strip()

    while text.startswith("("):
        depth = 0
        end = -1

        for position, char in enumerate(text):
            depth += (char == "(") - (char == ")")

            if depth == 0:
                end = position
                break

        if end < 0:
            return None

        if end != len(text) - 1:
            return text

        text = text[1:-1].strip()

    return text


def _conjuncts(predicate: str) -> list[str] | None:
    """The top-level ``AND`` operands of a deparsed predicate, each unwrapped, or ``None`` when
    it cannot be split — a reading this declines is one the caller refuses."""

    body = _unwrap(_LITERAL.sub("''", predicate))

    if body is None:
        return None

    parts: list[str] = []
    depth = start = position = 0
    upper = body.upper()

    while position < len(body):
        char = body[position]
        depth += (char == "(") - (char == ")")

        if depth == 0 and upper.startswith(" AND ", position):
            parts.append(body[start:position])
            position = start = position + len(" AND ")
            continue

        position += 1

    parts.append(body[start:])
    unwrapped = [_unwrap(part) for part in parts]

    if depth != 0 or any(part is None for part in unwrapped):
        return None

    return [part for part in unwrapped if part is not None]


def _excluded_column(conjunct: str) -> str | None:
    """The column *conjunct* holds non-null, when it is exactly ``<column> IS NOT NULL``."""

    match = _NULL_EXCLUSION.match(conjunct)

    if match is None:
        return None

    quoted, bare = match.groups()

    return quoted.replace('""', '"') if quoted is not None else bare


def _null_exclusions(predicate: str | None) -> frozenset[str]:
    """The columns the top-level conjuncts of *predicate* hold ``IS NOT NULL``."""

    parts = _conjuncts(predicate) if predicate is not None else None

    return frozenset(
        column for part in parts or () if (column := _excluded_column(part)) is not None
    )


def _excludes_only_nulls(
    predicate: str,
    columns: frozenset[str],
    nullable: Sequence[str],
) -> bool:
    """Whether *predicate* is a conjunction of ``IS NOT NULL`` over fields of the tuple that
    excludes every nullable one — the only restriction an unfiltered ``skip_null`` admits."""

    parts = _conjuncts(predicate)

    if not parts:
        return False

    excluded = [_excluded_column(part) for part in parts]

    if any(column is None or column not in columns for column in excluded):
        return False

    return frozenset(nullable) <= frozenset(excluded)


_NULL_REJECTING: Final[frozenset[str]] = frozenset({"$eq", "$gt", "$gte", "$lt", "$lte"})
"""Operators no null satisfies, in the in-memory matcher and in SQL alike."""


def _forced_non_null(where: QueryFilterExpression | None) -> frozenset[str]:  # type: ignore[valid-type]
    """The fields every row *where* selects holds a non-null value in.

    Read off the top-level conjunction only — a ``$null: false``, a comparison against a value
    (the parser refuses a null operand there) or an ``$in`` whose list holds no null. A
    disjunction, a negation or anything nested is not interpreted: a field this cannot prove
    non-null keeps the stricter reading.
    """

    if where is None:
        return frozenset()

    found: set[str] = set()

    def collect(node: object) -> None:
        match node:
            case QueryAnd(items):
                for item in items:
                    collect(item)

            case QueryField(name, op, value) if op == "$null" and value is False:
                found.add(name)

            case QueryField(name, op, _) if op in _NULL_REJECTING:
                found.add(name)

            case QueryField(name, op, value) if (
                op == "$in" and isinstance(value, (list, tuple)) and None not in value
            ):
                found.add(name)

            case _:
                pass

    collect(QueryFilterExpressionParser.parse(where))

    return frozenset(found)


# ....................... #

_RANGE_CALL = re.compile(r"\b\w*range\s*\((('[^']*'|[^()'])*)\)")
"""A range constructor call and its arguments — ``daterange(a, b, '[]')`` and its siblings.

Quoted strings are consumed whole, because three of the four bounds literals contain a
parenthesis and a naive scan ends the argument list inside ``'[)'``. Nested *calls* end the
match on purpose: a constructor whose arguments are themselves expressions is one this refuses
to interpret rather than half-parse."""

_OVERLAPS_AFTER = re.compile(r"\s+WITH\s+&&")
"""The operator an exclusion constraint's range element must carry to mean "overlaps"."""

_BOUNDS_LITERAL = re.compile(r"'(\[\)|\[\]|\(\]|\(\))'")
"""The four bounds conventions, as Postgres spells them in a range constructor's third argument."""

BTREE_GIST: Final[str] = "btree_gist"
"""The extension that lets an exclusion constraint compare a scalar key with ``=``.

Named here and nowhere near the contract: a guarantee declares a property, and which extension
makes the mechanism available is this backend's business."""


def _key_elements_compare_equal(definition: str, key: frozenset[str]) -> bool:
    """Whether every key column appears as its own ``<column> WITH =`` element.

    The catalog names an exclusion constraint's plain columns and not the operator attached to
    each, so this reads the deparsed text. It matters: a key element compared with anything
    other than ``=`` groups different rows than the declaration does, and a constraint that
    merely *mentions* the column would pass a check that only looked at names.
    """

    return all(
        re.search(rf"(?<![A-Za-z0-9_]){re.escape(column)}\s+WITH\s+=", definition) is not None
        for column in key
    )


def _range_over(definition: str, period: tuple[str, str]) -> frozenset[str]:
    """The bounds conventions of the range constructors built over *period*, in that order.

    Order matters and is checked: ``daterange(valid_to, valid_from, '[]')`` names both declared
    fields and is a different expression — an inverted range is empty, so the constraint it
    builds excludes nothing while the catalog shows an exclusion constraint over the right
    columns.

    A two-argument constructor contributes ``"[)"``, Postgres's documented default and the
    reason a correct migration need not spell it. A constructor whose third argument is not one
    of the four literals contributes nothing, so it satisfies no declaration — the fail-closed
    half, since an expression this cannot read is one whose convention is unknown.
    """

    start, end = period
    found: set[str] = set()

    for call in _RANGE_CALL.finditer(definition):
        parts = [part.strip() for part in call.group(1).split(",")]

        if len(parts) < 2 or not _is_column(parts[0], start) or not _is_column(parts[1], end):
            continue

        # The overlap operator, not merely a range over the right columns: a range element
        # compared with `=` refuses two *identical* periods and takes every other overlapping
        # pair, which is a different property wearing this one's columns.
        if not _OVERLAPS_AFTER.match(definition, call.end()):
            continue

        if len(parts) == 2:
            found.add("[)")
            continue

        literal = _BOUNDS_LITERAL.search(parts[2])

        if literal is not None:
            found.add(literal.group(1))

    return frozenset(found)


_CONSTRAINT_WHERE = re.compile(r"\)\s+WHERE\s+(.+)$", re.DOTALL)
"""The trailing predicate of a deparsed partial EXCLUDE constraint, if it carries one."""

_CONSTRAINT_CHARACTERISTICS = re.compile(
    r"(?<=\))\s+DEFERRABLE(?:\s+INITIALLY\s+(?:DEFERRED|IMMEDIATE))?\s*$"
)
"""The deferral clause ``pg_get_constraintdef`` appends after a deferrable constraint's closing
parenthesis. Stripped before the predicate is read: left in, it names ``DEFERRABLE`` and
``DEFERRED``, so a quoted column spelled that way would read as restricted on. Deferral itself is
read from ``condeferred``, never from this text."""


def _constraint_predicate(definition: str) -> str | None:
    """The ``WHERE`` predicate of a partial EXCLUDE constraint, or ``None`` for a full one.

    Read off the deparsed text because the catalog keeps an exclusion constraint's predicate
    nowhere a validator can reach structurally: ``conbin`` is the whole expression tree and
    ``pg_get_constraintdef`` is what renders it.
    """

    match = _CONSTRAINT_WHERE.search(_CONSTRAINT_CHARACTERISTICS.sub("", definition))

    return match.group(1).strip() if match is not None else None


def _is_column(argument: str, column: str) -> bool:
    """Whether *argument* is *column* itself rather than an expression mentioning it.

    ``pg_get_constraintdef`` deparses a bare column reference as the bare name, optionally cast.
    Anything else — a function call, an arithmetic expression, a literal — is something this
    check does not interpret, and an argument it cannot read is one the guarantee cannot claim.
    """

    bare = argument.split("::", 1)[0].strip().strip('"')

    return bare == column


# ....................... #


async def _require_overlap_mechanisms(
    introspector: PostgresIntrospector,
    spec: PostgresDocumentSchemaSpec,
) -> frozenset[str]:
    """Refuse a declared non-overlap guarantee with no exclusion constraint behind it.

    The sibling of :func:`_require_guarantee_mechanisms` for the other member, and the same
    doctrine: reconciliation proved Postgres *can* keep this, and this asks whether the
    deployment's migration did. Nothing is created.

    Four ways a constraint can exist and still not be the mechanism:

    * its key columns are not exactly the declared key, or one of them is compared with an
      operator other than ``=``, so rows the guarantee separates are compared — or not
      compared — by something other than the declaration;
    * its range expression is not built over both period fields, in that order — an inverted
      range cannot even be constructed, so every ordinary row fails to insert while the catalog
      shows a constraint over the right columns;
    * it is not partial where the guarantee is filtered, or its predicate does not mention the
      fields the filter selects on — the case that matters, because a predicate over the wrong
      column leaves exactly the rows the guarantee covers unconstrained. A constraint partial
      where the declaration is not counts for nothing either: it covers fewer rows than the
      property claims;
    * it carries a **different bounds convention** than the declaration. The two conventions
      differ on exactly one day, which is the day a boundary bug lives on, so a ``'[]'``
      declaration validated against a ``'[)'`` constraint is the failure this check exists for;
    * its deferral disagrees with ``holds``, for the reason the uniqueness pass gives. Unlike a
      uniqueness, a partial EXCLUDE constraint can also be deferred, so a filtered non-overlap
      holding at commit has a mechanism.

    Deliberately no validity check, unlike the uniqueness pass: Postgres refuses ``NOT VALID``
    on an EXCLUDE constraint and has no concurrent build for one, so the half-built state that
    check guards against cannot arise here.

    Returns the names of the constraints that keep the declared guarantees.
    """

    guarantees = [g for g in spec.guarantees if isinstance(g, NonOverlapping)]
    matched: set[str] = set()

    if not guarantees:
        return frozenset()

    relation = spec.write_relation or spec.read_relation
    schema, table = relation

    constraints = await introspector.exclusion_constraints(schema=schema, relation=table)
    column_types = await introspector.get_column_types(schema=schema, relation=table)

    for guarantee in guarantees:
        key = frozenset(guarantee.key)
        start, end = guarantee.period

        # A filter over a column the constraint does not restrict on cannot narrow the rows it
        # covers, so the predicate has to name every field the declaration selects on — the
        # same floor the uniqueness pass puts under a partial index.
        predicate_columns = (
            collect_filter_field_roots(guarantee.where)
            if guarantee.where is not None
            else frozenset()
        )

        at_commit = guarantee.holds == "commit"
        deferral_mismatch = False

        for constraint in constraints:
            # Equality, not containment: an extra scalar key column *weakens* the constraint,
            # because two rows then have to match on that column too before they conflict. A
            # constraint over (tenant_id, root_id) lets two rows share a root_id across tenants,
            # which is exactly what a guarantee keyed on root_id alone says cannot happen.
            if key != constraint.columns or not _key_elements_compare_equal(
                constraint.definition, key
            ):
                continue

            if guarantee.bounds not in _range_over(constraint.definition, (start, end)):
                continue

            predicate = _constraint_predicate(constraint.definition)

            if predicate_columns:
                if predicate is None or any(
                    not _predicate_names(predicate, column) for column in predicate_columns
                ):
                    continue

            elif predicate is not None:
                continue

            if constraint.initially_deferred != at_commit:
                deferral_mismatch = True
                continue

            matched.add(constraint.name)
            break

        else:
            extension_missing = not await introspector.extension_installed(name=BTREE_GIST)
            range_fn = _range_function(column_types.get(start))

            raise exc.configuration(
                _deferral_refusal(
                    spec_name=str(spec.name),
                    relation=f"{schema}.{table}",
                    described=(
                        f"no two rows per ({', '.join(guarantee.key)}) hold overlapping periods"
                    ),
                    holds=guarantee.holds,
                    ddl=_overlap_ddl(
                        schema=schema, table=table, guarantee=guarantee, range_fn=range_fn
                    ),
                )
                if deferral_mismatch
                else _overlap_refusal(
                    spec_name=str(spec.name),
                    schema=schema,
                    table=table,
                    guarantee=guarantee,
                    range_fn=range_fn,
                    extension_missing=extension_missing,
                ),
                details={
                    "document": spec.name,
                    "relation": f"{schema}.{table}",
                    "key": list(guarantee.key),
                    "period": list(guarantee.period),
                },
            )

    return frozenset(matched)


# ....................... #


def _range_function(start: PostgresType | None) -> str:
    """The range constructor matching the period's start column.

    Only the printed DDL depends on this — the check itself reads columns and bounds, so a type
    this does not know still validates against whatever constructor the migration used.
    """

    base = (start.base if start is not None else "").lower()

    if base.startswith("timestamp"):
        return "tstzrange" if "with time zone" in base or base.endswith("tz") else "tsrange"

    return "daterange"


# ....................... #


def _overlap_refusal(
    *,
    spec_name: str,
    schema: str,
    table: str,
    guarantee: NonOverlapping,
    range_fn: str,
    extension_missing: bool,
) -> str:
    """The message for a non-overlap guarantee with no constraint behind it, carrying the DDL."""

    key_list = ", ".join(guarantee.key)
    start, end = guarantee.period
    predicate_columns = (
        sorted(collect_filter_field_roots(guarantee.where)) if guarantee.where is not None else []
    )
    ddl = _overlap_ddl(schema=schema, table=table, guarantee=guarantee, range_fn=range_fn)

    extension = (
        f"  CREATE EXTENSION IF NOT EXISTS {BTREE_GIST};  -- not installed; "
        f"gist cannot compare {key_list} with = without it\n"
        if extension_missing
        else ""
    )

    among = f" among the rows {', '.join(predicate_columns)} selects" if predicate_columns else ""

    return (
        f"Document {spec_name!r} guarantees no two rows per ({key_list}) hold overlapping "
        f"periods over ({start}, {end}) with bounds {guarantee.bounds!r}{among}, and "
        f"{schema}.{table} has no EXCLUDE constraint that keeps it. A constraint carrying a "
        "different bounds convention does not count: the two disagree on exactly one boundary "
        "value, which is the one a reader would trust it for. The migration is what satisfies "
        f"a guarantee — nothing here creates one. This would:\n{extension}  {ddl}"
    )


def _overlap_ddl(
    *,
    schema: str,
    table: str,
    guarantee: NonOverlapping,
    range_fn: str,
) -> str:
    """The EXCLUDE constraint that keeps *guarantee*, deferred when it holds at commit."""

    start, end = guarantee.period
    key_elements = ", ".join(f"{field} WITH =" for field in guarantee.key)
    predicate_columns = (
        sorted(collect_filter_field_roots(guarantee.where)) if guarantee.where is not None else []
    )
    restriction = (
        f" WHERE (<a condition over {', '.join(predicate_columns)}>)" if predicate_columns else ""
    )

    return (
        f"ALTER TABLE {schema}.{table} ADD EXCLUDE USING gist ("
        f"{key_elements}, {range_fn}({start}, {end}, '{guarantee.bounds}') WITH &&)"
        f"{restriction}{_DEFERRED if guarantee.holds == 'commit' else ''};"
    )


# ....................... #

_DEFERRED: Final[str] = " DEFERRABLE INITIALLY DEFERRED"


def _unique_ddl(
    *,
    schema: str,
    table: str,
    columns: tuple[str, ...],
    predicate_columns: frozenset[str],
    nulls_not_distinct: bool,
    holds: GuaranteeMoment,
) -> str | None:
    """The DDL that keeps a uniqueness, or ``None`` when Postgres has no mechanism for it.

    A partial uniqueness is only an index and a deferred one is only a constraint, and
    ``CREATE UNIQUE INDEX`` has no ``DEFERRABLE`` clause — so a uniqueness filtered by ``where``
    holding at commit has nothing to print. Wiring refuses that declaration first; startup can
    still meet it when it runs without the port being resolved. ``skip_null`` is not partial
    here: a plain unique constraint already treats a tuple holding a null as distinct, so it
    prints the constraint, deferred when it holds at commit.
    """

    column_list = ", ".join(columns)
    deferred = _DEFERRED if holds == "commit" else ""

    if predicate_columns:
        if deferred:
            return None

        return (
            f"CREATE UNIQUE INDEX CONCURRENTLY ON {schema}.{table} ({column_list}) "
            f"WHERE <a condition over {', '.join(sorted(predicate_columns))}>;"
        )

    nulls = " NULLS NOT DISTINCT" if nulls_not_distinct else ""

    return f"ALTER TABLE {schema}.{table} ADD UNIQUE{nulls} ({column_list}){deferred};"


# ....................... #


def _deferral_refusal(
    *,
    spec_name: str,
    relation: str,
    described: str,
    holds: GuaranteeMoment,
    ddl: str,
) -> str:
    """The message for a mechanism right in every respect but when the database checks it.

    Names the deferral rather than the columns: the operator has already indexed those, and a
    refusal describing them again reads as a missing migration when the migration is there.
    """

    if holds == "always":
        return (
            f"Document {spec_name!r} guarantees {described} after every write, and the "
            f"constraint on {relation} that would keep it is DEFERRABLE INITIALLY DEFERRED — "
            "checked only at commit. The two stores would then disagree: the in-memory store "
            "refuses the write that breaks it, and this database accepts it until commit. "
            'Declare holds="commit" if a transaction is meant to pass through the violation, or '
            "recreate the constraint without INITIALLY DEFERRED."
        )

    return (
        f'Document {spec_name!r} guarantees {described} at commit (holds="commit"), and the '
        f"constraint on {relation} that would keep it is checked per statement — not "
        "DEFERRABLE INITIALLY DEFERRED — so a transaction the declaration lets pass through a "
        "violation fails at the write. A constraint's deferral is fixed when it is created; "
        f"recreate it deferred:\n  {ddl}"
    )


# ....................... #


def _guarantee_refusal(
    *,
    spec_name: str,
    schema: str,
    table: str,
    columns: tuple[str, ...],
    predicate_columns: frozenset[str],
    nulls_not_distinct: bool,
    nulls_distinct: bool,
    nullable: Sequence[str],
    ddl: str | None,
) -> str:
    """The message for a guarantee with no index behind it, carrying the DDL that would serve.

    Split out because the refusal is most of the value here: an operator reading it has to be
    able to write the migration without opening the code, and which index is missing depends on
    three axes that the caller has already worked out.
    """

    column_list = ", ".join(columns)
    filtered = bool(predicate_columns)

    if ddl is None:
        return (
            f"Document {spec_name!r} guarantees at most one row per ({column_list}) at commit, "
            "among the rows its `where` selects, and Postgres has no mechanism for that: a "
            "deferrable uniqueness is a constraint, a partial one is an index, and a unique "
            "constraint cannot be partial. Declare it to hold always, or drop the filter."
        )

    why = " among the rows its filter selects, and " if filtered else ", and "
    missing = (
        f"{schema}.{table} has no valid partial unique index on those columns whose predicate "
        f"mentions {', '.join(sorted(predicate_columns))}"
        if filtered
        else f"{schema}.{table} has no valid unique index on those columns"
    )
    nulls = (
        f" declared NULLS NOT DISTINCT — {', '.join(nullable)} is nullable, and Postgres lets "
        "two rows share a tuple containing a null unless the index says otherwise, while the "
        "guarantee does not"
        if nulls_not_distinct
        else f" that leaves nulls distinct — {', '.join(nullable)} is nullable and skip_null "
        "exempts a tuple holding a null, which an index declared NULLS NOT DISTINCT refuses"
        if nulls_distinct
        else ""
    )

    return (
        f"Document {spec_name!r} guarantees at most one row per ({column_list})"
        + why
        + missing
        + nulls
        + ". The migration is what satisfies a guarantee — nothing here creates one. "
        f"This would:\n  {ddl}"
    )


# ....................... #

_ON_DELETE_TYPES: Final[dict[str, frozenset[str]]] = {
    "cascade": frozenset({"c"}),
    "set_null": frozenset({"n"}),
    "restrict": frozenset({"r", "a"}),
}
"""The ``confdeltype`` values that keep each declared action; see
:func:`_reference_mismatch` for the two that need more than the action."""

_ON_DELETE_SQL: Final[dict[str, str]] = {
    "cascade": "CASCADE",
    "set_null": "SET NULL",
    "restrict": "RESTRICT",
}

_UNDECLARED_ACTIONS: Final[dict[str, str]] = {"c": "cascade", "n": "set_null"}
"""The delete actions that change rows, which an undeclared foreign key is reported for."""


def _pairs_match(key: ForeignKeyInfo, reference: Reference) -> bool:
    """Whether *key* pairs exactly the reference's fields with its referenced fields, in any
    order, alone or beside the tenant column."""

    pairs = frozenset(key.columns)
    wanted = frozenset(zip(reference.fields, reference.references, strict=True))

    return wanted <= pairs <= wanted | {(TENANT_ID_FIELD, TENANT_ID_FIELD)}


def _reference_mismatch(key: ForeignKeyInfo, fields: tuple[str, ...]) -> str | None:
    """Why *key*, carrying the declared action, still does not do what the in-memory store does.

    A deferred ``NO ACTION`` checks at commit, so a transaction deleting the children after the
    parent passes there and is refused here. A ``SET NULL`` must clear exactly the *fields* the
    in-memory store clears, the reference's ``set_null_fields``: a plain one clears every column
    of the key, so it keeps them only when they are all of its columns — never beside the tenant
    column, which a delete must not clear. Naming them, as Postgres 15 can, keeps a subset.

    :returns: The reason, for the refusal, or ``None`` when *key* keeps the reference.
    """

    if key.on_delete == "a" and key.initially_deferred:
        return (
            f"{key.name} is NO ACTION deferred to commit, where the in-memory store refuses at once"
        )

    if key.on_delete != "n":
        return None

    every = frozenset(column for column, _ in key.columns)
    cleared = frozenset(key.set_null_columns) if key.set_null_columns else every
    wanted = frozenset(fields)

    if cleared == wanted:
        return None

    extra = ", ".join(sorted(cleared - wanted))

    if key.set_null_columns is None:
        return (
            f"{key.name} clears {extra} too; clearing {', '.join(fields)} alone beside it needs "
            "Postgres 15 or later"
        )

    if not key.set_null_columns:
        return f"{key.name} clears every column of the key, {extra} included"

    return (
        f"{key.name} clears ({', '.join(key.set_null_columns)}), where the in-memory store "
        f"clears ({', '.join(fields)})"
    )


async def _require_reference_mechanisms(
    introspector: PostgresIntrospector,
    spec: PostgresDocumentSchemaSpec,
) -> frozenset[str]:
    """Refuse a declared reference whose foreign key is not in the database, naming the DDL.

    Returns the names of the foreign keys that keep the declared references, so the
    undeclared-key warning can tell those from the rest.

    The key must pair the reference's fields with its referenced fields (``id`` for a single
    field) on the relation the referenced spec is bound to — exactly those pairs, in any order,
    alone or beside a tenant column referencing the tenant column — and must apply the declared
    delete action. ``restrict`` is kept by ``RESTRICT`` and by an immediate ``NO ACTION``: a
    hard delete through the document port maps either refusal to ``conflict``, as the in-memory
    store raises it. A ``set_null`` reference needs the columns it clears nullable, or every
    delete reaching a row would fail. The parent must be bound in the same module: a foreign key
    lives in one database.
    """

    references = [g for g in spec.guarantees if isinstance(g, Reference)]

    if not references:
        return frozenset()

    schema, table = spec.write_relation or spec.read_relation
    keys = await introspector.foreign_keys(schema=schema, relation=table)
    matched: set[str] = set()

    for reference in references:
        fields = reference.fields
        cleared = reference.set_null_fields or fields
        through = reference.field or fields
        target = spec.bound_relations.get(reference.spec)
        details = {
            "document": spec.name,
            "relation": f"{schema}.{table}",
            "fields": list(fields),
            "references": reference.spec,
        }

        if target is None:
            raise exc.configuration(
                f"Document {spec.name!r} references {reference.spec!r}, which this Postgres "
                "module does not bind to a fixed relation, so no foreign key can keep the "
                f"reference. Bind {reference.spec!r} in the same module, or drop the reference.",
                details=details,
            )

        if reference.on_delete == "set_null":
            columns = await introspector.get_column_types(schema=schema, relation=table)

            for field in cleared:
                column = columns.get(field)

                if column is not None and column.not_null:
                    raise exc.configuration(
                        f"Document {spec.name!r} sets {field!r} to null when its "
                        f"{reference.spec!r} row is deleted, but {schema}.{table}.{field} is NOT "
                        "NULL, so Postgres would refuse that delete. Drop the NOT NULL, or pick "
                        "another on_delete.",
                        details=details,
                    )

        pairs = list(zip(fields, reference.references, strict=True))
        reason: str | None = None
        tenant_kept = False
        # Keys over the same pairs that keep something else: dropped before the right one is
        # added, or the old ON DELETE stays in force beside it.
        stale: list[str] = []

        for key in keys:
            if key.referenced != target or not _pairs_match(key, reference):
                continue

            if key.on_delete in _ON_DELETE_TYPES[reference.on_delete]:
                mismatch = _reference_mismatch(key, cleared)

                if mismatch is None:
                    matched.add(key.name)
                    break

                reason = mismatch
                # Beside the tenant column, which Postgres 15 can leave as it is.
                tenant_kept = (
                    key.on_delete == "n"
                    and key.set_null_columns is not None
                    and len(key.columns) > len(pairs)
                )

            stale.append(key.name)

        else:
            action = _ON_DELETE_SQL[reference.on_delete]
            parent = f"{target[0]}.{target[1]}"
            declared = f"({', '.join(fields)}) to {parent} ({', '.join(reference.references)})"

            if tenant_kept:
                # Keep the tenant pairing the existing key has.
                pairs.insert(0, (TENANT_ID_FIELD, TENANT_ID_FIELD))

            if reference.on_delete == "set_null" and frozenset(cleared) != frozenset(
                column for column, _ in pairs
            ):
                # Clear the declared fields alone, leaving the rest of the key.
                action = f"SET NULL ({', '.join(cleared)})"

            columns_sql = ", ".join(column for column, _ in pairs)
            targets_sql = ", ".join(referenced for _, referenced in pairs)
            ddl = [f"ALTER TABLE {schema}.{table} DROP CONSTRAINT {name};" for name in stale]
            ddl.append(
                f"ALTER TABLE {schema}.{table} ADD FOREIGN KEY ({columns_sql}) "
                f"REFERENCES {parent} ({targets_sql}) ON DELETE {action};"
            )

            raise exc.configuration(
                f"Document {spec.name!r} references {reference.spec!r} through {through!r} with "
                f"on_delete={reference.on_delete!r}, and {schema}.{table} has no foreign key "
                f"from {declared} with ON DELETE {action}"
                + (f" ({reason})" if reason is not None else "")
                + ". The migration is what satisfies a reference — nothing here creates one. "
                "This would:\n  " + "\n  ".join(ddl),
                details=details,
            )

    return frozenset(matched)


# ....................... #


@attrs.define(slots=True, frozen=True, kw_only=True)
class _UniqueKey:
    """One unique key a spec declares, in the terms the narrowing check reads it."""

    columns: tuple[str, ...]
    """Its columns, led by the tenant column where the spec keeps it per tenant."""

    filtered: bool = False
    """Whether it holds only among the rows a ``where`` selects."""

    skips_nulls: bool = True
    """Whether two rows holding a null in its columns never collide on it."""


def _unique_keys(spec: PostgresDocumentSchemaSpec) -> list[_UniqueKey]:
    """The unique keys *spec* declares, each over the columns of the index that keeps it, as
    the schema diff derives them: every uniqueness guarantee and unique required index, led by
    the tenant column on a tenant-aware spec, and the configured conflict target as written."""

    declared = [
        (g.fields, g.where is not None, g.skip_null)
        for g in spec.guarantees
        if isinstance(g, UniqueTogether)
    ]
    declared += [
        (index.fields, False, index.skip_null) for index in spec.required_indexes if index.unique
    ]
    keys = [
        _UniqueKey(
            columns=(TENANT_ID_FIELD, *fields)
            if spec.tenant_aware and TENANT_ID_FIELD not in fields
            else fields,
            filtered=filtered,
            skips_nulls=skips_nulls,
        )
        for fields, filtered, skips_nulls in declared
    ]

    if spec.conflict_target is not None:
        keys.append(_UniqueKey(columns=spec.conflict_target))

    return keys


def _narrowed_key(
    index: UniqueIndexInfo,
    keys: Sequence[_UniqueKey],
    *,
    nullable: frozenset[str],
) -> tuple[str, ...] | None:
    """The columns of the declared key *index* covers only part of, or ``None``.

    Such an index refuses two rows that differ only in the columns it leaves out, which the key
    allows. How either side compares nulls does not change that: two rows that hold the same
    values in the index's columns and different ones in the rest are refused all the same.

    Not reported when its predicate names a column it leaves out, since that predicate may hold
    the column to one value, and whether it does is the database's to decide; nor when another
    declared key sits inside the index and refuses every pair the index refuses. A filtered key
    never does, as it holds among the rows it selects only. Nor does one that lets two rows
    holding a null in its *nullable* columns through, beside an index that counts nulls as one
    value. Expression indexes never get here, as :meth:`PostgresIntrospector.unique_indexes`
    skips them.
    """

    if any(
        not key.filtered
        and frozenset(key.columns) <= index.columns
        and not (index.nulls_not_distinct and key.skips_nulls and nullable & set(key.columns))
        for key in keys
    ):
        return None

    for key in keys:
        if not index.columns < frozenset(key.columns):
            continue

        if index.predicate is None or not any(
            _predicate_names(index.predicate, column)
            for column in key.columns
            if column not in index.columns
        ):
            return key.columns

    return None


async def _warn_undeclared_mechanisms(
    introspector: PostgresIntrospector,
    spec: PostgresDocumentSchemaSpec,
    *,
    write_relation: tuple[str, str],
    write_column_types: dict[str, PostgresType],
    conflict_target: Sequence[str],
    declared: frozenset[str],
) -> None:
    """Warn about each unique index, EXCLUDE constraint and foreign key deleting or clearing
    rows (``ON DELETE CASCADE``/``SET NULL``) on the write relation that no guarantee declares.

    The reverse of the passes above, and a warning rather than a refusal: the index is not
    wrong, but the in-memory store does not know about it, so Postgres refuses with ``conflict``
    a write that a test or simulation run accepted. The primary key is left out, and so is any
    index over all its columns, which refuses no write the key would not: every store keeps a
    document's identity. Without a primary key, the conflict target stands in for it. A conflict
    target over other columns is reported like any index: it refuses a duplicate the in-memory
    store accepts.

    *declared* names the mechanisms the passes above matched to a guarantee, so an index over
    declared columns that keeps something else — partial behind an unfiltered declaration, or
    the reverse — is still reported.

    A unique index over part of a declared unique key is reported even when
    :attr:`~PostgresDocumentSchemaSpec.warn_undeclared` is off (see :func:`_narrowed_key`): it
    refuses rows the spec allows, whoever owns the spec, and on a framework-owned table it is
    most likely one that an earlier, narrower key left behind.
    """

    keys = _unique_keys(spec)

    if not spec.warn_undeclared and not keys:
        return

    schema, table = write_relation
    identity = frozenset(
        await introspector.get_primary_key_columns(schema=schema, relation=table) or conflict_target
    )
    nullable = frozenset(name for name, found in write_column_types.items() if not found.not_null)

    for index in await introspector.unique_indexes(schema=schema, relation=table):
        if index.primary or (identity and identity <= index.columns) or index.name in declared:
            continue

        if (narrowed := _narrowed_key(index, keys, nullable=nullable)) is not None:
            logger.warning(
                "Postgres schema validation for document %r: unique index %s on %s.%s is over "
                "(%s), part of the unique key (%s) the spec declares, so it refuses rows that "
                "differ only in (%s), which that key allows. Drop it once the key's own index "
                "exists.",
                spec.name,
                index.name,
                schema,
                table,
                ", ".join(column for column in narrowed if column in index.columns),
                ", ".join(narrowed),
                ", ".join(column for column in narrowed if column not in index.columns),
            )
            continue

        if not spec.warn_undeclared:
            continue

        # A tenant-aware spec cannot name the tenant column, and need not: its guarantees are
        # already kept per tenant, which is what an index over that column plus them keeps.
        fields = index.columns

        if spec.tenant_aware and len(fields) > 1:
            fields -= {TENANT_ID_FIELD}

        parts = [f"fields={tuple(sorted(fields))!r}"]

        if not index.nulls_not_distinct and any(
            column in write_column_types and not write_column_types[column].not_null
            for column in index.columns
        ):
            parts.append("skip_null=True")

        if index.initially_deferred:
            parts.append('holds="commit"')

        restriction = (
            f" and a `where` selecting the rows of ({index.predicate})"
            if index.predicate is not None
            else ""
        )

        logger.warning(
            "Postgres schema validation for document %r: unique index %s on %s.%s is declared "
            "by no guarantee, so the in-memory store accepts writes it refuses. Declare it: "
            "UniqueTogether(%s)%s.",
            spec.name,
            index.name,
            schema,
            table,
            ", ".join(parts),
            restriction,
        )

    if not spec.warn_undeclared:
        return

    for constraint in await introspector.exclusion_constraints(schema=schema, relation=table):
        if constraint.name in declared:
            continue

        logger.warning(
            "Postgres schema validation for document %r: EXCLUDE constraint %s on %s.%s is "
            "declared by no guarantee, so the in-memory store accepts writes it refuses. "
            "Declare it: NonOverlapping(key=%r, period=..., bounds=...) matching %s.",
            spec.name,
            constraint.name,
            schema,
            table,
            tuple(sorted(constraint.columns)),
            constraint.definition,
        )

    for key in await introspector.foreign_keys(schema=schema, relation=table):
        action = _UNDECLARED_ACTIONS.get(key.on_delete)

        if action is None or key.name in declared:
            continue

        referenced = next(
            (name for name, relation in spec.bound_relations.items() if relation == key.referenced),
            f"<the spec bound to {key.referenced[0]}.{key.referenced[1]}>",
        )
        # The tenant pairing goes without saying, as a declared reference may sit beside it.
        tenant = (TENANT_ID_FIELD, TENANT_ID_FIELD)
        pairs = [pair for pair in key.columns if pair != tenant] or list(key.columns)
        columns = tuple(column for column, _ in pairs)

        if len(pairs) == 1 and pairs[0][1] == ID_FIELD:
            names = f"field={pairs[0][0]!r}"

        else:
            names = f"fields={columns!r}, references={tuple(target for _, target in pairs)!r}"

        # What the key clears: the columns `SET NULL (…)` names, or every column of the key.
        named = key.set_null_columns or tuple(column for column, _ in key.columns)
        kept = tuple(column for column in named if column != TENANT_ID_FIELD) or columns
        clears = (
            f", set_null_fields={kept!r}"
            if action == "set_null" and frozenset(kept) < frozenset(columns)
            else ""
        )
        declaration = f"Reference({names}, spec={referenced!r}, on_delete={action!r}{clears})"

        if action == "set_null" and tenant in key.columns and TENANT_ID_FIELD in named:
            # A row cleared out of its tenant is nothing a declaration keeps: name the key that
            # clears the rest alone, which the declaration then matches.
            columns_sql = ", ".join(column for column, _ in key.columns)
            targets_sql = ", ".join(target for _, target in key.columns)
            ddl = (
                f"ALTER TABLE {schema}.{table} DROP CONSTRAINT {key.name}; "
                f"ALTER TABLE {schema}.{table} ADD CONSTRAINT {key.name} FOREIGN KEY "
                f"({columns_sql}) REFERENCES {key.referenced[0]}.{key.referenced[1]} "
                f"({targets_sql}) ON DELETE SET NULL ({', '.join(kept)});"
            )
            logger.warning(
                "Postgres schema validation for document %r: foreign key %s on %s.%s clears "
                "%s when its parent row is deleted, moving the row out of its tenant, which no "
                "guarantee declares. Migrate it (Postgres 15 or later): %s Then declare it: %s.",
                spec.name,
                key.name,
                schema,
                table,
                TENANT_ID_FIELD,
                ddl,
                declaration,
            )
            continue

        logger.warning(
            "Postgres schema validation for document %r: foreign key %s on %s.%s is declared "
            "by no guarantee, so the in-memory store keeps rows its ON DELETE %s changes. "
            "Declare it: %s.",
            spec.name,
            key.name,
            schema,
            table,
            _ON_DELETE_SQL[action],
            declaration,
        )


# ....................... #


async def _validate_document(
    introspector: PostgresIntrospector,
    spec: PostgresDocumentSchemaSpec,
) -> None:
    """Assert one spec's relations expose the columns implied by its Pydantic models."""

    declared = (
        await _require_guarantee_mechanisms(introspector, spec)
        | await _require_overlap_mechanisms(introspector, spec)
        | await _require_reference_mechanisms(introspector, spec)
    )

    read_need = frozenset(
        (stored_field_names_for(spec.read_model, include_computed=False) | spec.materialized)
        - spec.read_omit_fields,
    )
    await _require_columns(
        introspector,
        schema=spec.read_relation[0],
        relation=spec.read_relation[1],
        required=read_need,
        label=f"{spec.name} read",
        since=spec.columns_since,
    )

    await _validate_relation_models(
        introspector,
        schema=spec.read_relation[0],
        relation=spec.read_relation[1],
        models=[
            (
                spec.read_model,
                spec.read_omit_fields,
                f"{spec.name} read",
            ),
        ],
        read=True,
        sealed_fields=spec.sealed_fields,
    )

    if spec.write_relation is not None:
        if spec.write_domain_model is None or spec.write_create_model is None:
            raise exc.internal(
                f"Document {spec.name!r}: write_relation requires "
                "write_domain_model and write_create_model.",
            )

        write_need = (
            _write_field_names_union(
                spec.write_domain_model,
                spec.write_create_model,
                spec.write_update_model,
            )
            | spec.materialized
        ) - spec.write_omit_fields

        if spec.tenant_aware:
            write_need = write_need | {TENANT_ID_FIELD}

        await _require_columns(
            introspector,
            schema=spec.write_relation[0],
            relation=spec.write_relation[1],
            required=write_need,
            label=f"{spec.name} write",
            since=spec.columns_since,
        )

        write_models: list[tuple[type[BaseModel], frozenset[str], str]] = [
            (
                spec.write_domain_model,
                spec.write_omit_fields,
                f"{spec.name} write domain",
            ),
            (
                spec.write_create_model,
                spec.write_omit_fields,
                f"{spec.name} write create",
            ),
        ]

        if spec.write_update_model is not None:
            write_models.append(
                (
                    spec.write_update_model,
                    spec.write_omit_fields,
                    f"{spec.name} write update",
                ),
            )

        await _validate_relation_models(
            introspector,
            schema=spec.write_relation[0],
            relation=spec.write_relation[1],
            models=write_models,
            sealed_fields=spec.sealed_fields,
        )

        if spec.tenant_aware:
            await _validate_tenant_column(
                introspector,
                schema=spec.write_relation[0],
                relation=spec.write_relation[1],
                label=f"{spec.name} write",
            )

        write_types = await introspector.get_column_types(
            schema=spec.write_relation[0],
            relation=spec.write_relation[1],
        )
        _warn_read_not_subset_of_write(spec=spec, write_column_types=write_types)
        _warn_unused_tenant_column(spec=spec, write_column_types=write_types)

        conflict_target = await resolve_write_conflict_target(
            introspector,
            schema=spec.write_relation[0],
            relation=spec.write_relation[1],
            configured=spec.conflict_target,
            document_label=spec.name,
        )
        await _warn_undeclared_mechanisms(
            introspector,
            spec,
            write_relation=spec.write_relation,
            write_column_types=write_types,
            conflict_target=conflict_target,
            declared=declared,
        )

    if spec.history_relation is not None:
        hist_need = (
            frozenset(stored_field_names_for(DocumentHistory, include_computed=False))
            - spec.history_omit_fields
        )

        if spec.tenant_aware:
            hist_need = hist_need | {TENANT_ID_FIELD}

        await _require_columns(
            introspector,
            schema=spec.history_relation[0],
            relation=spec.history_relation[1],
            required=hist_need,
            label=f"{spec.name} history",
        )

        await _validate_relation_models(
            introspector,
            schema=spec.history_relation[0],
            relation=spec.history_relation[1],
            models=[
                (
                    DocumentHistory,
                    spec.history_omit_fields,
                    f"{spec.name} history",
                ),
            ],
        )

        if spec.tenant_aware:
            await _validate_tenant_column(
                introspector,
                schema=spec.history_relation[0],
                relation=spec.history_relation[1],
                label=f"{spec.name} history",
            )


# ....................... #

_DOCUMENT_REFUSAL_KINDS: Final = frozenset({ExceptionKind.INTERNAL, ExceptionKind.CONFIGURATION})
"""Kinds one document's refusal is raised as; an error of another kind is not about a document."""


def _refusal(failures: Sequence[tuple[str, CoreException]]) -> CoreException:
    """The one refusal as it is, or several as one error naming each document."""

    if len(failures) == 1:
        return failures[0][1]

    return exc.internal(
        f"Postgres schema validation refused {len(failures)} documents:"
        + "".join(f"\n  - {name}: {e.summary}" for name, e in failures),
        code="postgres_schema_documents_refused",
        details={
            "failures": [
                {"document": name, "code": e.code, "summary": e.summary, "details": e.details}
                for name, e in failures
            ],
        },
    )


async def validate_postgres_document_schemas(
    introspector: PostgresIntrospector,
    specs: Sequence[PostgresDocumentSchemaSpec],
) -> None:
    """Assert each spec's relations expose the columns implied by the Pydantic models.

    Every spec is checked, so one startup names every document refused. A single refusal is
    raised as it is. An error that is not about one document, such as a lost connection or a
    missing introspection partition, stops the checks at once; the refusals found before it
    are raised in its place, chained from it.

    :param introspector: Catalog introspector for the database the specs map to.
    :param specs: The documents to check.
    :raises CoreException: ``internal``, code ``postgres_schema_documents_refused``, when
        several documents are refused: ``details["failures"]`` lists each one's ``document``,
        ``code``, ``summary`` and ``details``.
    """

    failures: list[tuple[str, CoreException]] = []

    for spec in specs:
        try:
            await _validate_document(introspector, spec)

        except exc as e:
            if (
                e.kind not in _DOCUMENT_REFUSAL_KINDS
                or e.code == "introspection_partition_required"
            ):
                # The hook skips on a missing partition: a document already refused must not
                # be skipped with it.
                if failures:
                    raise _refusal(failures) from e

                raise

            failures.append((spec.name, e))

    if failures:
        raise _refusal(failures)
