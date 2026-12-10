"""Specifications for document models and storage layout."""

import functools
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from datetime import datetime
from types import UnionType
from typing import Annotated, Any, Generic, TypeAliasType, TypeVar, Union, get_args, get_origin
from uuid import UUID

import attrs
from pydantic import (
    BaseModel,
    Field,
    PlainSerializer,
    PydanticUserError,
    TypeAdapter,
    ValidationError,
    WrapSerializer,
)

from forze.application._logger import logger
from forze.base.exceptions import exc
from forze.base.primitives import advisory_lock_key, str_frozenset
from forze.base.scrubbing import sanitize_pydantic_errors
from forze.base.serialization import stored_field_names_for
from forze.base.validators import require_bool_flags
from forze.domain.constants import ID_FIELD
from forze.domain.models import (
    AggregateRoot,
    BaseDTO,
    Document,
    ReplaceOnUpdate,
    replace_on_update_fields,
)
from forze.domain.models.document import is_invariant_check

from ..base import BaseSpec
from ..cache import CacheSpec
from ..conformity import (
    DerivedReadField,
    ReadConformity,
    derive_lenient_read_fields,
    validate_derived_read_fields,
    validate_lenient_read_fields,
    validate_materialized_computed,
)
from ..crypto import FieldEncryption
from ..guarantees import (
    NonOverlapping,
    Reference,
    SerializedBy,
    StorageGuarantee,
    StorageGuarantees,
    UniqueTogether,
    implied_guarantees_of,
)
from ..querying import (
    QueryFieldPolicy,
    QueryFilterLimits,
    QuerySortExpression,
    collect_filter_field_roots,
)
from ..querying.field_policy import validate_field_policy
from ..querying.field_types import unwrap_annotated
from ..querying.sort_resolution import read_fields_for_model, validate_sort_fields
from .codecs import DocumentCodecs, document_codecs_for_spec
from .value_objects import DocumentIndex
from .write_types import DocumentWriteTypes

# ----------------------- #


def _admits_none(annotation: object) -> bool:
    """Whether *annotation* accepts ``None`` — an optional field, however it is spelled.

    Walks the union rather than matching ``T | None`` textually, so an alias, a nested union
    and ``Optional[T]`` all read the same; ``Annotated`` metadata and ``type`` aliases are
    read through.
    """

    annotation = unwrap_annotated(annotation)

    if annotation is None or annotation is type(None):
        return True

    return get_origin(annotation) in (Union, UnionType) and any(
        _admits_none(arg) for arg in get_args(annotation)
    )


R = TypeVar("R", bound=BaseModel)

# Any is default to avoid separate spec for read-only documents
D = TypeVar("D", bound=Document, default=Any)
C = TypeVar("C", bound=BaseDTO, default=Any)
U = TypeVar("U", bound=BaseDTO, default=Any)

# ....................... #


def _normalize_derived(
    value: Mapping[str, DerivedReadField | None],
) -> Mapping[str, DerivedReadField]:
    """``None`` is the marker spelling: a field derived with no join to resolve it."""

    return {
        name: declared if declared is not None else DerivedReadField()
        for name, declared in dict(value).items()
    }


# ....................... #


def require_whole_update_matching(
    dto: BaseModel, *, document: str, domain: type[Document] | None = None
) -> None:
    """Refuse an ``update_matching`` patch that sets a field to a mapping or a model.

    ``update_matching`` writes its patch as it is, with no domain update, so such a value
    would replace the stored one with the fragment it names, where ``update`` and
    ``update_matching_strict`` merge it. A list or a scalar replaces the stored value either
    way and is allowed, and so is a field *domain* marks
    :class:`~forze.domain.models.ReplaceOnUpdate`, which an update replaces too, when the
    value is one of the field's type. ``None`` is allowed and stores ``NULL``, though an
    update resets a field with a non-null default to that default; use
    ``update_matching_strict`` for that.

    :param document: The document's name, for the message.
    :param domain: The document's domain model, whose marked fields are allowed.
    :raises CoreException: ``precondition`` (``update_matching_merge_unsupported``)
        naming the fields; ``validation`` (``update_matching_replacement_invalid``) for a
        value a marked field's type refuses.
    """

    whole = {
        name
        for name in dto.model_fields_set
        if isinstance(getattr(dto, name), (Mapping, BaseModel))
    }
    replaced = replace_on_update_fields(domain) if domain is not None else frozenset[str]()

    if merged := sorted(whole - replaced):
        raise exc.precondition(
            f"update_matching cannot merge into {merged} on {document!r}: it would store the "
            "patch in place of the stored value. Use update_matching_strict.",
            code="update_matching_merge_unsupported",
            details={"document": document, "fields": merged},
        )

    if domain is None or not whole:
        return

    # Stored whole and never read back through the domain here, a partial model or a
    # mistyped mapping would leave a row the domain cannot load.
    sent = dto.model_dump(include=whole, exclude_unset=True)

    for name in sorted(whole):
        try:
            _stored_as(domain, name).validate_python(sent[name])

        except ValidationError as error:
            raise exc.validation(
                f"update_matching cannot store {name!r} on {document!r}: the domain replaces "
                "it whole, so the patch must hold a whole value of its type.",
                code="update_matching_replacement_invalid",
                details={
                    "document": document,
                    "field": name,
                    "errors": sanitize_pydantic_errors(list(error.errors())),
                },
            ) from error


# Annotation metadata that changes how a field dumps, not what it accepts.
_SERIALIZERS = (PlainSerializer, WrapSerializer)

# The domain path diffs python-mode dumps, where a JSON-only serializer never runs.
_PYTHON_MODE_USES = frozenset({"always", "unless-none"})


def _own_decorators(domain: type[Document], kind: str) -> list[Any]:
    """The pydantic decorators of *kind* *domain* declares or overrides beyond :class:`Document`'s.

    Compared by function, not name: a domain re-declaring a base validator under its name
    replaces what it does. The create-time invariant check :class:`Document` attaches to a
    class with invariants is not the domain's own: the invariants are.
    """

    def _func(decorator: Any) -> Any:
        return getattr(decorator.func, "__func__", decorator.func)

    base = getattr(Document.__pydantic_decorators__, kind)

    return [
        decorator
        for name, decorator in getattr(domain.__pydantic_decorators__, kind).items()
        if (name not in base or _func(base[name]) is not _func(decorator))
        and not is_invariant_check(_func(decorator))
    ]


def _field_metadata(field: Any) -> Iterator[Any]:
    """A field's ``Annotated`` metadata at every level: its own (``field.metadata``) and any
    nested in its type, as in ``list[Annotated[int, Field(gt=0)]]`` or behind a ``type``
    alias, which pydantic applies to each item."""

    yield from field.metadata

    seen: set[int] = set()

    def _nested(tp: Any) -> Iterator[Any]:
        origin = get_origin(tp)
        args = get_args(tp)

        if origin is Annotated:
            yield from args[1:]
            yield from _nested(args[0])
            return

        # A named alias hides its value from get_args; unwrap it once (aliases may recurse).
        alias = tp if isinstance(tp, TypeAliasType) else origin
        if isinstance(alias, TypeAliasType) and id(alias) not in seen:
            seen.add(id(alias))
            yield from _nested(alias.__value__)

        for arg in args:
            yield from _nested(arg)

    yield from _nested(field.annotation)


def _validated_fields(domain: type[Document]) -> frozenset[str]:
    """The fields *domain* checks or rewrites beyond their type: a field validator of its own
    (``"*"`` for every field) or a constraint (``Field(gt=0)``, ``AfterValidator``, …) at any
    level of its annotation."""

    names: set[str] = set()

    for decorator in _own_decorators(domain, "field_validators"):
        names.update(decorator.info.fields)

    names.update(
        name
        for name, field in domain.model_fields.items()
        if any(not isinstance(m, (*_SERIALIZERS, ReplaceOnUpdate)) for m in _field_metadata(field))
    )

    return frozenset(names)


def _serialized_fields(domain: type[Document]) -> frozenset[str]:
    """The fields *domain* dumps other than as their type does in python mode: a field
    serializer of its own (``"*"`` for every field) or a ``PlainSerializer``/``WrapSerializer``
    annotation at any level of its type, unless it runs for JSON only."""

    names: set[str] = set()

    for decorator in _own_decorators(domain, "field_serializers"):
        if decorator.info.when_used in _PYTHON_MODE_USES:
            names.update(decorator.info.fields)

    names.update(
        name
        for name, field in domain.model_fields.items()
        if any(
            isinstance(m, _SERIALIZERS) and m.when_used in _PYTHON_MODE_USES
            for m in _field_metadata(field)
        )
    )

    return frozenset(names)


def _merged(annotation: Any) -> bool:
    """Whether a value of *annotation* may be a mapping, which a domain update merges into the
    stored one rather than replaces: a pydantic model, a mapping (``TypedDict`` included), or
    ``Any``.
    Only a union is looked into; a list or tuple of mappings is replaced whole."""

    annotation = unwrap_annotated(annotation)

    if annotation is Any:
        return True

    origin = get_origin(annotation)

    if origin in (Union, UnionType):
        return any(_merged(arg) for arg in get_args(annotation))

    # A serializer changes what is stored, not the value an update merges into.
    if origin is Annotated:
        return _merged(get_args(annotation)[0])

    target = origin or annotation

    # A ``TypedDict`` is a ``dict`` at runtime, so a mapping here.
    return isinstance(target, type) and issubclass(target, (BaseModel, Mapping))


def _without_none(annotation: Any) -> frozenset[Any]:
    """*annotation*'s members other than ``None``: what a value of it is when it is set."""

    if get_origin(annotation) in (Union, UnionType):
        return frozenset(arg for arg in get_args(annotation) if arg is not type(None))

    return frozenset({annotation})


# ....................... #


def _holds_instant(annotation: Any, seen: frozenset[int] = frozenset()) -> bool:
    """Whether *annotation* admits a ``datetime``, at any level of a union, alias or
    ``Annotated``."""

    if id(annotation) in seen:
        return False

    if isinstance(annotation, TypeAliasType):
        annotation = annotation.__value__

    if isinstance(annotation, type) and issubclass(annotation, datetime):
        return True

    return any(_holds_instant(arg, seen | {id(annotation)}) for arg in get_args(annotation))


def _refuse_unholdable(domain: type[Document], fields: Iterable[str], *, scope: str) -> None:
    """Refuse a key whose values a hold cannot derive as the write path derives them.

    A write keys the value its domain model holds after every validator, read back from the
    store for a stored row, or the stored mapping itself. A hold sees only the caller's value
    and the field's type, so a validator that rewrites the value, a serializer that changes its
    stored form, or an instant the store returns in the session's time zone, would lock an
    owner no write takes.
    """

    if _own_decorators(domain, "model_validators") or _own_decorators(domain, "root_validators"):
        raise exc.configuration(
            f"Spec {scope!r} cannot hold a write lock: its domain {domain.__name__} has a model "
            "validator, which can rewrite a key field after the type check a hold runs, so the "
            "hold could lock an owner no write takes.",
        )

    if _own_decorators(domain, "model_serializers"):
        raise exc.configuration(
            f"Spec {scope!r} cannot hold a write lock: its domain {domain.__name__} has a model "
            "serializer, which can change the stored form of a key field a write keys, so the "
            "hold could lock an owner no write takes.",
        )

    validated = {
        name
        for kind in ("field_validators", "validators")
        for decorator in _own_decorators(domain, kind)
        for name in decorator.info.fields
    }
    serialized = {
        name
        for decorator in _own_decorators(domain, "field_serializers")
        for name in decorator.info.fields
    }

    for name in fields:
        if name in validated or "*" in validated:
            raise exc.configuration(
                f"Spec {scope!r} cannot hold a write lock by {name!r}: the domain validates "
                "that field with a validator of its own, which a hold does not run, so the hold "
                "could lock an owner no write takes.",
            )

        if (
            name in serialized
            or "*" in serialized
            or any(isinstance(m, _SERIALIZERS) for m in _field_metadata(domain.model_fields[name]))
        ):
            raise exc.configuration(
                f"Spec {scope!r} cannot hold a write lock by {name!r}: the domain serializes "
                "that field with a serializer of its own, which can change the stored form a "
                "write keys, so the hold could lock an owner no write takes.",
            )

        if _holds_instant(domain.model_fields[name].annotation):
            raise exc.configuration(
                f"Spec {scope!r} cannot hold a write lock by {name!r}: it is a datetime, which a "
                "write keys as the store returns it, in the session's time zone, so a hold "
                "cannot derive the same key.",
            )


def require_hold_in_transaction(in_transaction: bool) -> None:
    """Refuse a write-lock hold outside a transaction, where it would end with its statement.

    :raises CoreException: ``precondition`` (``document_hold_outside_transaction``).
    """

    if not in_transaction:
        raise exc.precondition(
            "A write lock is held until the transaction ends, so hold() must run inside one: "
            "outside it, the lock would be released before anything is read.",
            code="document_hold_outside_transaction",
        )


@functools.cache
def _stored_as(domain: type[Document], field: str) -> TypeAdapter[Any]:
    info = domain.model_fields[field]
    # With the field's own constraints and the model's config, as the model applies them; not
    # the whole ``FieldInfo``, whose model-only attributes (``frozen``, ``alias``) mean
    # nothing on a bare ``TypeAdapter`` and make pydantic warn.
    constraints = [*info.metadata]

    if info.discriminator is not None:
        constraints.append(Field(discriminator=info.discriminator))

    form: Any = Annotated[info.annotation, *constraints] if constraints else info.annotation

    try:
        return TypeAdapter(form, config=domain.model_config)

    # A model, dataclass or TypedDict refuses an outer config: it validates under its own,
    # in the model too. Any other error recurs below.
    except PydanticUserError:
        return TypeAdapter(form)


def serialization_keys(
    declarations: Sequence[SerializedBy],
    owners: Sequence[Mapping[str, Any]],
    *,
    domain: type[Document],
    scope: str,
    tenant: UUID | None,
    as_stored: Callable[[dict[str, Any]], Mapping[str, Any]] | None = None,
) -> list[int]:
    """The lock keys a write for each of *owners* takes, sorted and without repeats.

    Each owner names the fields of one of *declarations*' keys. Its values are validated
    against those fields' types and constraints under the domain's config, so an id passed as
    a string locks the owner a write with a UUID locks. A key the write path derives otherwise
    is refused (:func:`_refuse_unholdable`).

    :param declarations: The spec's ``SerializedBy`` declarations.
    :param owners: One mapping per owner, from each key field to its value.
    :param domain: The domain model, whose fields carry the key.
    :param scope: The spec's name, which every key carries.
    :param tenant: The tenant every key carries, or ``None`` for a spec without tenancy.
    :param as_stored: Each owner's validated values as the store keeps them, where it rounds or
        pads them, so a key is the one its writes take; ``None`` where it keeps them as they are.
    :returns: The keys, in the order a holder takes them.
    :raises CoreException: ``configuration`` when nothing is declared, when no owner is named,
        when an owner's fields are not exactly the fields of a declared key, or when a key
        field is a datetime or one the domain validates or serializes with a validator or
        serializer of its own.
    """

    if not declarations:
        raise exc.configuration(
            f"Spec {scope!r} declares no SerializedBy, so its writes take no lock to hold.",
        )

    if not owners:
        raise exc.configuration("Holding a write lock needs at least one owner; got none.")

    by_fields = {frozenset(d.key): d for d in declarations}
    keys: set[int] = set()

    for owner in owners:
        declared = by_fields.get(frozenset(owner))

        if declared is None:
            raise exc.configuration(
                f"Spec {scope!r} serializes writes by "
                f"{' or '.join(repr(d.key) for d in declarations)}; an owner naming "
                f"{tuple(owner)!r} matches none of them.",
            )

        _refuse_unholdable(domain, declared.key, scope=scope)
        values = {f: _stored_as(domain, f).validate_python(owner[f]) for f in declared.key}

        if as_stored is not None:
            values = dict(as_stored(values))

        keys.add(
            advisory_lock_key(scope, tenant, *declared.key, *(values[f] for f in declared.key))
        )

    return sorted(keys)


# ....................... #


def _already_declared(implied: StorageGuarantee, declared: StorageGuarantees) -> bool:
    """Whether *declared* already says what *implied* does.

    A declared uniqueness over the same fields counts whatever its filter, null exemption or
    moment: an author who narrowed it to the live rows meant the narrower property, and keeping
    the implied one beside it would ask for a second index and refuse what the first allows.
    """

    if isinstance(implied, UniqueTogether):
        fields = frozenset(implied.fields)

        return any(
            isinstance(g, UniqueTogether) and frozenset(g.fields) == fields for g in declared
        )

    return implied in declared


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class DocumentSpec(BaseSpec, Generic[R, D, C, U]):
    """Declarative specification for a document aggregate."""

    read: type[R]
    """Read specification for the document aggregate."""

    write: DocumentWriteTypes[D, C, U] | None = None
    """Write specification for the document aggregate."""

    history_enabled: bool = False
    """Enable history for the document aggregate. Defaults to ``False``."""

    hard_delete: bool = True
    """Whether a row of this aggregate may be erased. Defaults to ``True``.

    ``False`` declares that no document operation erases a row: the document factory registers
    no ``kill`` operation, so no generated route or tool reaches one, and the command port
    refuses ``kill``/``kill_many`` from any caller. Soft deletion is unaffected. Outside the
    document port, a tenant provisioner with ``drop_on_deprovision=True`` still drops a tenant's
    whole schema or database, and a statement run through a backend client or a raw-query
    escape hatch can still delete rows."""

    materialized: frozenset[str] = attrs.field(
        factory=frozenset,
        converter=str_frozenset,
    )
    """``@computed_field`` names on the read and domain models that are persisted
    (written to storage) so they can be filtered and sorted on, instead of being
    recomputed only between the database and the interface.

    The derivation stays defined once on the model (the ``@computed_field``); this
    only opts that derived value into storage. A materialized field must be a
    ``@computed_field`` on both the read and domain models and must **not** be a
    settable field on any create/update command (a derived value cannot be set
    directly). Empty by default."""

    read_conformity: ReadConformity = "strict"
    """Storage-conformity level. ``strict`` (default): every read field must map to a
    column. ``lenient``: auto-derive :attr:`lenient_read_fields` from the read model —
    every defaulted, non-identity, non-:attr:`materialized` field (static defaults only)
    becomes absent-tolerant. Explicit :attr:`lenient_read_fields` are always included on
    top. See :attr:`resolved_lenient_read_fields`."""

    lenient_read_fields: frozenset[str] = attrs.field(
        factory=frozenset,
        converter=str_frozenset,
    )
    """Read-model field names permitted to be **absent** from the read relation.

    A lenient field is not stored: it is dropped from the read projection and
    rehydrated from its model default on every read, and a relational backend's
    startup schema check tolerates the missing column instead of failing. Use it
    for fields that exist in code ahead of (or independently of) the physical
    column — e.g. during an expand/contract migration, or a read-model display
    field that the write/domain model does not persist.

    Each name must be a non-computed read-model field, must carry a default (be
    non-required), must not be an identity/audit field
    (``id``/``rev``/``created_at``/``last_update_at``), and must not also be
    :attr:`materialized` (a field is either stored or not). Lenient fields are
    removed from the filter/sort/aggregate allow-sets, since a column that is not
    there cannot be queried. Empty by default (strict — every read field must map
    to storage).

    Read-side only: if a lenient field is also a stored field on the write/domain
    model over the same relation, startup write-schema validation still requires
    its column."""

    write_omit_fields: frozenset[str] = attrs.field(
        factory=frozenset,
        converter=str_frozenset,
    )
    """Domain-model field names that are **not** persisted to the write relation.

    The write side of :attr:`lenient_read_fields`: such a field is **silently
    stripped** from every write (insert/update), its column is not required by
    startup schema validation, and it hydrates from the domain model's default on
    read-back. Because the value is dropped, this is **explicit-only** — never
    auto-derived by :attr:`read_conformity` — and each name must be a non-computed,
    non-identity domain field carrying a default. Requires a :attr:`write` spec.

    Use it for a domain field computed or stored elsewhere (not on this table).
    Empty by default."""

    derived_read_fields: Mapping[str, DerivedReadField] = attrs.field(
        factory=dict[str, DerivedReadField],
        converter=_normalize_derived,
    )
    """Read-model field names the **backend produces**, not this aggregate's writes.

    A view that joins a supplier, projects a nested reference object, or sums sibling
    rows delivers read fields no write of this aggregate produces. Map each to ``None``
    to mark it derived and leave its value to the relation, or to a
    :class:`~forze.application.contracts.conformity.DerivedReadField` naming a source
    spec, the key field and the field to read — or the fields an expanded reference
    projects into a nested object — which the mock will join itself.

    **Marking is the floor and covers every shape** — a joined column, a nested object,
    a ``COALESCE`` aggregate, a ``CASE`` expression. Resolving is available only for the
    narrow case of one row reached by one key — one of its fields, or several as a nested
    reference object; there is deliberately no expression language, because evaluating
    one would make the mock a second query engine with divergences of its own.

    Unlike :attr:`lenient_read_fields` a derived field **needs no default** and may
    be required — a joined display name usually is. That is the distinction between
    the two: leniency reconstructs from the model, derivation reads another row. A
    field cannot be both, nor also :attr:`materialized` or
    :attr:`write_omit_fields`.

    Real backends are unaffected at runtime — the view already produces the column, so
    it is read from storage as before, and startup schema validation stops requiring a
    *write* column for it. In ``forze_mock`` a resolved field is joined on read, and a
    marked field is read from the stored row, which is where a seed
    (:class:`~forze_mock.seeding.SpecSeed`) or a test puts it. Either way a view-backed
    aggregate becomes reachable in tests, which it is not otherwise.

    Derived fields are removed from the filter/sort/aggregate allow-sets and cannot
    be sealed at rest, for the same reason a lenient field cannot: there is no
    column of this aggregate's own to query or to encrypt. Empty by default."""

    sensitive: bool = False
    """Read model carries credential/secret material (password hashes, token digests);
    generated external surfaces (HTTP route generators, MCP tools/resources) must refuse
    to project it. Defaults to ``False``."""

    cache: CacheSpec | None = None
    """Cache specification for the document aggregate."""

    default_sort: QuerySortExpression | None = None
    """Default ``sorts`` when callers omit them (required for read models without ``id``)."""

    query_policy: QueryFieldPolicy | None = None
    """Optional allow-sets restricting which fields a governed caller may filter / sort by.
    ``None`` (default) allows every read-model field. Drives discovery and (when enforced)
    boundary validation."""

    filter_limits: QueryFilterLimits | None = None
    """Bounds on the filters this document's queries accept; ``None`` keeps the parser's defaults.

    Every backend serving the spec parses filters under these limits, the mock included, and
    so does a generated route or tool that passes a caller's filter through. For an internal
    read that matches a long id list, raise ``max_in_size`` around that read with
    :func:`~forze.application.contracts.querying.bind_max_in_size` instead of here. A backend
    with a lower hard cap of its own (Firestore's ``in``) refuses past it either way."""

    query_params: type[BaseModel] | None = None
    """Optional **query-parameter contract** — a Pydantic model whose fields are typed values a
    handler binds per read via ``ctx.document.query(spec).with_parameters(...)``. A supporting
    backend applies them as query-scoped session settings the underlying relation reads internally
    (e.g. a Postgres view reading ``current_setting``), so the parameter can drive logic an outer
    filter cannot reach. The full read DSL composes on top, unchanged. When declared, binding is
    **mandatory** (a read without ``with_parameters`` fails closed). ``None`` (default) = an
    ordinary, unparametrized read."""

    encryption: FieldEncryption | None = None
    """Field-encryption policy: which stored fields are sealed at rest, and how (see
    :class:`FieldEncryption`).

    ``None`` (default) = no field encryption. When set, a backend that wires a keyring
    transparently seals :attr:`FieldEncryption.encrypted` / :attr:`FieldEncryption.searchable`
    on write and decrypts on read; the rest stay plaintext and queryable. Requires a
    ``KeyringDepKey`` in the deps (and a ``DeterministicCipherDepKey`` when ``searchable`` is
    non-empty). The same policy object should be shared with the ``SearchSpec`` over this
    table so their fields and record-id binding cannot drift."""

    codecs: DocumentCodecs[R, D, C, U] | None = attrs.field(
        default=None,
        eq=False,
        repr=False,
    )
    """Optional codec overrides; defaults are derived from model types."""

    declared_guarantees: StorageGuarantees = attrs.field(default=(), alias="guarantees")
    """What the store serving this document must enforce, declared as properties of the data.

    Passed as ``guarantees``; read :attr:`guarantees`, which adds what the domain model implies.

    A guarantee is reconciled against the resolved adapter's declaration when the port is
    built, so a backend that cannot keep one refuses at wiring rather than at the first write
    that would have violated it. Nothing here creates an index or a constraint: the deployment's
    migration is what satisfies a guarantee, and startup validation is what says whether it did.

    Empty by default, and empty asks for nothing — the reconciliation is inert for a spec that
    declares no guarantee, which is every spec that has not opted in."""

    required_indexes: tuple[DocumentIndex, ...] = ()
    """Indexes this aggregate's correctness relies on that are not storage guarantees (see
    :class:`~forze.application.contracts.document.DocumentIndex`), such as a unique login name
    checked before it is inserted.

    Unlike :attr:`guarantees`, nothing refuses a store that cannot keep one. A store that can
    keeps it, and one that cannot ignores it. Each must name stored fields of the write domain
    model. Empty by default.

    A store that prints its tables grades a unique one required, since without it two writes
    can each insert a row, and a plain one recommended, since without it reads are only
    slower."""

    # ....................... #

    @functools.cached_property
    def guarantees(self) -> StorageGuarantees:
        """The declared guarantees, plus what the write domain model implies and they do not
        already say (see :class:`~forze.application.contracts.guarantees.GuaranteeImplying`).

        A declared uniqueness over the same fields replaces an implied one, so a spec never asks
        for two indexes over the same fields. Read off the spec rather than added by whoever
        builds a port: resolution memoizes a port per spec value, so the mock, the
        reconciliation and the startup validator all see this one tuple.
        """

        declared = self.declared_guarantees

        if self.write is None:
            return declared

        implied = [
            g
            for g in implied_guarantees_of(self.write["domain"])
            if not _already_declared(g, declared)
        ]

        return (*declared, *implied) if implied else declared

    # ....................... #

    @property
    def resolved_codecs(self) -> DocumentCodecs[R, D, C, U]:
        """Codecs for this aggregate (explicit or auto-derived)."""

        if self.codecs is not None:
            return self.codecs

        return document_codecs_for_spec(
            read=self.read,
            write=self.write,
            history_enabled=self.history_enabled,
            materialized=self.materialized,
        )

    # ....................... #

    @property
    def resolved_lenient_read_fields(self) -> frozenset[str]:
        """Effective lenient read fields: explicit plus, under ``read_conformity``
        ``"lenient"``, the auto-derived eligible fields. This is what every backend
        and query-axis consumer reads."""

        if self.read_conformity == "lenient":
            # Derived names are excluded from the auto-derivation, not just checked
            # against it: a derived field with a static default (`total: int = 0`) would
            # otherwise be auto-derived as lenient and then refused for overlapping with
            # its own declaration, making the spec unconstructible.
            return self.lenient_read_fields | derive_lenient_read_fields(
                self.read,
                exclude=self.materialized | frozenset(self.derived_read_fields),
            )

        return self.lenient_read_fields

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "sensitive")

        if self.materialized:
            self._validate_materialized()

        if self.lenient_read_fields:
            self._validate_lenient_read_fields()

        if self.write_omit_fields:
            self._validate_write_omit_fields()

        if self.derived_read_fields:
            self._validate_derived_read_fields()

        if self.guarantees:
            self._validate_guarantees()

        if self.required_indexes:
            self._validate_required_indexes()

        read_fields = self._read_query_fields()

        if self.default_sort is not None:
            validate_sort_fields(
                self.default_sort,
                read_fields=read_fields,
                spec_name=str(self.name),
                model=self.read,
                client_facing=False,
                # A default_sort naming a sealed field is the author's error, catchable at the
                # earliest point — the same guard SearchSpec already applies to its own.
                sealed=frozenset(
                    self.encryption.sealed_fields_in(self.default_sort) if self.encryption else ()
                ),
            )

        if self.query_policy is not None:
            validate_field_policy(
                self.query_policy,
                read_fields=read_fields,
                spec_name=str(self.name),
            )

        if self.encryption is not None:
            # Lenient and derived fields are not stored here, so neither can be
            # sealed at rest: there is no column of this aggregate's own to encrypt.
            self.encryption.validate_fields_exist(
                stored_field_names_for(self.read)
                - self.resolved_lenient_read_fields
                - frozenset(self.derived_read_fields),
                spec_name=self.name,
            )

        if self.query_params is not None and not (
            isinstance(self.query_params, type)  # pyright: ignore[reportUnnecessaryIsInstance]
            and issubclass(self.query_params, BaseModel)  # pyright: ignore[reportUnnecessaryIsInstance]
        ):
            raise exc.configuration(
                f"DocumentSpec.query_params for {self.name!r} must be a Pydantic BaseModel "
                "subclass."
            )

    # ....................... #

    def _read_query_fields(self) -> frozenset[str]:
        """Read-model fields a caller may project / filter / sort / aggregate on.

        Declared read fields plus :attr:`materialized`, minus
        :attr:`lenient_read_fields` (which have no backing column and so cannot be
        queried).
        """

        return (
            (read_fields_for_model(self.read) | self.materialized)
            - self.resolved_lenient_read_fields
            - frozenset(self.derived_read_fields)
        )

    # ....................... #

    def _validate_lenient_read_fields(self) -> None:
        """Validate lenient read fields are absent-tolerant and non-operative."""

        if overlap := self.lenient_read_fields & self.materialized:
            raise exc.configuration(
                f"Field(s) {sorted(overlap)} cannot be both materialized (stored) and "
                f"lenient (not stored) (spec {self.name!r}).",
            )

        validate_lenient_read_fields(
            model_type=self.read,
            lenient=self.lenient_read_fields,
            spec_name=self.name,
        )

    # ....................... #

    def _refuse_sealed_key(self, guarantee: SerializedBy) -> None:
        """Refuse serializing writes by a field whose stored value is ciphertext.

        Two rows carrying the same owner do not carry the same bytes once the field is sealed —
        an authenticated encryption scheme gives each write its own nonce — so a key derived
        from the stored value would differ per row and the two writers would contend with
        nobody. The declaration would read as a rule and serialize nothing.

        The same guard sort keys and indexed content fields already get, for the same reason:
        a role that needs to *compare* values cannot be filled by ciphertext.

        :raises CoreException: ``configuration`` naming the sealed fields.
        """

        if self.encryption is None:
            return

        sealed = self.encryption.sealed_fields_in(guarantee.key)

        if not sealed:
            return

        raise exc.configuration(
            f"Guarantee {guarantee.kind!r} on spec {self.name!r} serializes writes by "
            f"{sorted(sealed)}, which this aggregate stores encrypted. Each write seals its "
            "value under its own nonce, so two rows for one owner hold different bytes and a "
            "key derived from them would put the two writers on different locks — the "
            "declaration would serialize nothing. Key by a field stored in the clear.",
            details={"spec": str(self.name), "sealed": sorted(sealed)},
        )

    # ....................... #

    def _refuse_nullable_period_start(self, guarantee: NonOverlapping) -> None:
        """Refuse a non-overlap guarantee whose period can begin with a null.

        A store reads a null lower bound as *unbounded below* — the row has been in force since
        always — and refuses anything overlapping it. The in-memory store cannot say that:
        :class:`~forze.base.primitives.Period` models an open end and not an open start, so it
        would read the same row as carrying no period at all and accept the pair.

        That is the divergence the whole convention exists to prevent, so the declaration is
        refused rather than enforced two different ways. The aggregate mixins make the start
        non-null already; this catches a hand-written spec.

        :raises CoreException: ``configuration`` naming the field.
        """

        start = guarantee.period[0]
        field = self.read.model_fields.get(start)

        if field is None or not _admits_none(field.annotation):
            return

        raise exc.configuration(
            f"Guarantee {guarantee.kind!r} on spec {self.name!r} begins its period at {start!r}, "
            "which may hold a null. A store reads that as a period with no beginning and "
            "refuses everything overlapping it; the in-memory store has no way to say the same, "
            "so the two would disagree about exactly those rows. Make the field non-null, or "
            "drop the guarantee and accept that nothing prevents the overlap.",
            details={"spec": str(self.name), "field": start},
        )

    # ....................... #

    def _stored_guarantee_fields(self) -> frozenset[str]:
        """The fields on this aggregate's persisted row, which a guarantee may name."""

        stored = stored_field_names_for(self.read) - self.resolved_lenient_read_fields

        if self.derived_read_fields:
            stored -= frozenset(self.derived_read_fields)

        return stored

    # ....................... #

    def _models(self) -> list[type[BaseModel]]:
        """The read model, and the domain model when there is one."""

        return [self.read] + ([self.write["domain"]] if self.write is not None else [])

    # ....................... #

    def _refuse_unkeepable_reference(self, guarantee: Reference) -> None:
        """Refuse a reference no store can keep as declared.

        A field holding the parent's id that is not a ``UUID`` never equals that id, so no row
        would match it; a field holding another parent field is compared with that field's type
        once the parent is known (:meth:`reference_mismatches`). A sealed field holds ciphertext
        under a fresh nonce per write, so it never equals the value it encrypts either. A
        ``set_null`` reference over a field that cannot hold a null leaves a row its own models
        refuse to read back, and a foreign key would refuse the delete instead.

        :raises CoreException: ``configuration`` naming the field.
        """

        models = self._models()

        for field, referenced in zip(guarantee.fields, guarantee.references, strict=True):
            if referenced != ID_FIELD:
                continue

            for model in models:
                declared = model.model_fields.get(field)

                if declared is not None and _without_none(
                    unwrap_annotated(declared.annotation)
                ) != frozenset({UUID}):
                    raise exc.configuration(
                        f"Reference on spec {self.name!r} keys by {model.__name__}.{field}, which "
                        "is not a UUID, so it never equals the id of the row it names. Type it "
                        "UUID, or UUID | None.",
                        details={"spec": str(self.name), "field": field},
                    )

        if self.encryption is not None and (
            sealed := self.encryption.sealed_fields_in(guarantee.fields)
        ):
            raise exc.configuration(
                f"Reference on spec {self.name!r} keys by {sealed[0]!r}, which this aggregate "
                "stores encrypted: ciphertext never equals the value it seals, so no row would "
                "match its parent. Reference by a field stored in the clear.",
                details={"spec": str(self.name), "field": sealed[0]},
            )

        if guarantee.on_delete != "set_null":
            return

        for field in guarantee.set_null_fields or guarantee.fields:
            for model in models:
                declared = model.model_fields.get(field)

                if declared is not None and not _admits_none(declared.annotation):
                    raise exc.configuration(
                        f"Reference on spec {self.name!r} sets {field!r} to null when its parent "
                        f"is deleted, but {model.__name__}.{field} does not accept None. Make "
                        "the field optional, or pick another on_delete.",
                        details={"spec": str(self.name), "field": field},
                    )

    # ....................... #

    def reference_mismatches(
        self,
        reference: Reference,
        parent: "DocumentSpec[Any, Any, Any, Any]",
    ) -> list[str]:
        """Why *reference*, declared here, can match no row of *parent*, the spec it names.

        Checked once both specs are known — when a spec catalogue is reconciled — since a spec
        names its parent rather than holding it. A referenced field must be stored on
        *parent*'s row, in the clear, with the type of the field holding it here (``None``
        aside): a value of another type never equals it. ``id`` is left to the declaration's
        own check, since every document stores it as a ``UUID``.

        Referenced fields without ``id`` must also be unique on *parent*: an unfiltered
        :class:`~forze.application.contracts.guarantees.UniqueTogether` holding always, declared
        or implied, over exactly those fields in any order. Otherwise a row would name several
        parent rows, and Postgres creates no foreign key onto such columns. On a tenant-scoped
        parent that uniqueness is kept per tenant, which a key beside ``tenant_id`` references.

        :returns: One reason per mismatched pair or missing uniqueness; empty when every pair can
            match.
        """

        problems: list[str] = []
        stored = parent._stored_guarantee_fields()  # pyright: ignore[reportPrivateUsage]
        referenced_set = frozenset(reference.references)

        if ID_FIELD not in referenced_set and not any(
            isinstance(g, UniqueTogether)
            and g.where is None
            and g.holds == "always"
            and frozenset(g.fields) == referenced_set
            for g in parent.guarantees
        ):
            problems.append(
                f"{parent.name!r} declares no unfiltered UniqueTogether over "
                f"{sorted(referenced_set)} holding always, so a row could name several of its "
                "rows"
            )

        for field, referenced in zip(reference.fields, reference.references, strict=True):
            if referenced == ID_FIELD:
                continue

            if referenced not in stored:
                problems.append(f"{parent.name!r} does not store {referenced!r}")
                continue

            if parent.encryption is not None and parent.encryption.sealed_fields_in((referenced,)):
                problems.append(f"{parent.name!r} stores {referenced!r} encrypted")
                continue

            types = {
                _without_none(unwrap_annotated(declared.annotation))
                for owner, name in ((self, field), (parent, referenced))
                for model in owner._models()  # pyright: ignore[reportPrivateUsage]
                if (declared := model.model_fields.get(name)) is not None
            }

            if len(types) > 1:
                problems.append(
                    f"{field!r} is not typed as {parent.name!r}.{referenced} is, so it never "
                    "equals it"
                )

        return problems

    # ....................... #

    def _validate_guarantees(self) -> None:
        """Refuse a guarantee naming a field this aggregate does not store.

        A store reads the guarantee's fields off the persisted row, and a name that is not
        there reads as null — so a misspelling does not fail, it silently changes the property:
        every row shares one tuple of nulls, which either refuses every write or, under
        ``skip_null``, exempts all of them. Both are worse than a refusal, and neither is
        visible in the declaration.

        Checked against the stored fields rather than the read model's full surface, because a
        derived or lenient field is not on the row a store would compare — no backend could
        enforce uniqueness over it, and the in-memory store would compare a value the others
        never see.

        :raises CoreException: ``configuration`` when a guarantee names an unknown field.
        """

        stored = self._stored_guarantee_fields()

        for guarantee in self.guarantees:
            match guarantee:
                case UniqueTogether():
                    named = frozenset(guarantee.fields)
                    # The filter is checked with the fields and not after them: a name that is
                    # not on the row selects no rows at all, so the guarantee holds over the
                    # empty set and every duplicate it was declared to refuse is accepted. A
                    # vacuous guarantee is worse than a wrong one — nothing ever fails.
                    named |= (
                        collect_filter_field_roots(guarantee.where)
                        if guarantee.where is not None
                        else frozenset()
                    )

                case SerializedBy():
                    # The key is read off the row being written to decide which writes contend,
                    # so a name that is not there reads as null for every row and serializes
                    # the whole relation against itself — a different property, and a far more
                    # expensive one, arrived at silently.
                    named = frozenset(guarantee.key)
                    self._refuse_sealed_key(guarantee)

                case NonOverlapping():
                    named = frozenset(guarantee.key) | frozenset(guarantee.period)
                    self._refuse_nullable_period_start(guarantee)
                    # Same reasoning as the filtered uniqueness above: a filter over a field
                    # the row does not carry selects nothing, so the guarantee holds over the
                    # empty set and every overlap it was declared to refuse is accepted.
                    named |= (
                        collect_filter_field_roots(guarantee.where)
                        if guarantee.where is not None
                        else frozenset()
                    )

                case Reference():
                    # A name that is not there reads as null on every row, so no row ever
                    # references anything and the declared delete action never fires.
                    named = frozenset(guarantee.fields)
                    self._refuse_unkeepable_reference(guarantee)

            if unknown := named - stored:
                raise exc.configuration(
                    f"Guarantee {guarantee.kind!r} on spec {self.name!r} names "
                    f"{sorted(unknown)}, which this aggregate does not store. A store compares "
                    "the guarantee's fields on the persisted row and selects its rows with the "
                    "guarantee's filter; a name that is not there reads as null and quietly "
                    "changes the property rather than failing.",
                )

    # ....................... #

    def _validate_required_indexes(self) -> None:
        """Refuse a required index on a spec with no write side, or naming a field the write
        domain model does not store.

        A misspelled field would print an index over a column no write fills, so the index a
        registration relies on would never exist where it is needed. A :attr:`materialized`
        field is stored, and may be indexed.

        :raises CoreException: ``configuration``, code ``document_index_invalid``.
        """

        if self.write is None:
            raise exc.configuration(
                f"Spec {self.name!r} declares required_indexes but has no write model, so no "
                "store writes the rows they would index.",
                code="document_index_invalid",
            )

        # A materialized computed field is persisted too, so it can be indexed.
        stored = (
            stored_field_names_for(self.write["domain"], include_computed=False) | self.materialized
        ) - self.write_omit_fields

        for index in self.required_indexes:
            if unknown := frozenset(index.fields) - stored:
                raise exc.configuration(
                    f"A required index on spec {self.name!r} names {sorted(unknown)}, which "
                    "the write domain model does not store.",
                    code="document_index_invalid",
                )

    # ....................... #

    def _validate_derived_read_fields(self) -> None:
        """Validate derived read fields name real sources and claim no stored field."""

        names = frozenset(self.derived_read_fields)

        # Each collision is named separately: "cannot be both" is only useful when the
        # reader is told which other mechanism already claims the field. Only the
        # *explicit* lenient set collides — the auto-derived one excludes these names.
        if overlap := names & self.lenient_read_fields:
            raise exc.configuration(
                f"Field(s) {sorted(overlap)} cannot be both derived (read from another "
                f"relation) and lenient (rehydrated from the model default) "
                f"(spec {self.name!r}).",
            )

        if overlap := names & self.materialized:
            raise exc.configuration(
                f"Field(s) {sorted(overlap)} cannot be both derived (not stored here) "
                f"and materialized (stored here) (spec {self.name!r}).",
            )

        if overlap := names & self.write_omit_fields:
            raise exc.configuration(
                f"Field(s) {sorted(overlap)} cannot be both derived and write-omitted; "
                f"a derived field is never written in the first place "
                f"(spec {self.name!r}).",
            )

        if self.write is not None:
            # A field this aggregate persists is not derived from anywhere — it is
            # either an ordinary stored field or `materialized`. Left unchecked, the
            # Postgres write-schema validator would demand a column for it and fail
            # the boot with a message about the write relation, which describes the
            # symptom and not this declaration.
            domain = stored_field_names_for(self.write["domain"])

            if overlap := names & domain:
                raise exc.configuration(
                    f"Field(s) {sorted(overlap)} are derived but are also stored "
                    f"fields on the domain model; a field this aggregate writes is "
                    f"not derived from another relation (spec {self.name!r}).",
                )

            settable = stored_field_names_for(
                self.write["create_cmd"],
                include_computed=False,
            )

            if "update_cmd" in self.write:
                settable |= stored_field_names_for(
                    self.write["update_cmd"],
                    include_computed=False,
                )

            # The same rule `materialized` carries, for the same reason: a value the
            # backend produces is not one a caller sets. Without this, the command
            # would carry a field no write path can store.
            if collision := names & settable:
                raise exc.configuration(
                    f"Field(s) {sorted(collision)} are derived and cannot be settable "
                    f"on a create/update command (spec {self.name!r}); the value comes "
                    f"from another relation, not from the caller.",
                )

        validate_derived_read_fields(
            model_type=self.read,
            derived=self.derived_read_fields,
            spec_name=self.name,
        )

    def _validate_write_omit_fields(self) -> None:
        """Validate write-omit fields against the domain model and warn (silent drop)."""

        if self.write is None:
            raise exc.configuration(
                f"DocumentSpec {self.name!r}: write_omit_fields requires a write spec.",
            )

        domain = self.write["domain"]

        # Same absent-tolerant rules as a lenient read field, but on the domain
        # (persisted) model: exists, non-identity, carries a default for read-back.
        validate_lenient_read_fields(
            model_type=domain,
            lenient=self.write_omit_fields,
            spec_name=self.name,
        )

        logger.warning(
            "DocumentSpec %r: write_omit_fields %s are silently dropped on every write "
            "(not persisted) and hydrate from the domain default on read.",
            str(self.name),
            sorted(self.write_omit_fields),
        )

    # ....................... #

    def _validate_materialized(self) -> None:
        """Validate materialized fields exist as computed fields and never collide with commands."""

        validate_materialized_computed(
            self.read, self.materialized, spec_name=self.name, label="read"
        )

        if self.write is None:
            return

        domain = self.write["domain"]
        validate_materialized_computed(
            domain, self.materialized, spec_name=self.name, label="domain"
        )

        settable = stored_field_names_for(
            self.write["create_cmd"],
            include_computed=False,
        )

        if "update_cmd" in self.write:
            settable |= stored_field_names_for(
                self.write["update_cmd"],
                include_computed=False,
            )

        if collision := self.materialized & settable:
            raise exc.configuration(
                f"Field(s) {sorted(collision)} are materialized (derived) and "
                f"cannot be settable on a create/update command (spec {self.name!r}); "
                "a derived value is computed, not set directly.",  # nosec B608
            )

    # ....................... #

    def filterable_fields(self) -> frozenset[str]:
        """Field names a governed caller may filter on (policy allow-set, or all read fields)."""

        read_fields = self._read_query_fields()

        if self.query_policy is None:
            return read_fields

        return self.query_policy.resolve_filterable(read_fields)

    # ....................... #

    def sortable_fields(self) -> frozenset[str]:
        """Field names a governed caller may sort by (policy allow-set, or all read fields)."""

        read_fields = self._read_query_fields()

        if self.query_policy is None:
            return read_fields

        return self.query_policy.resolve_sortable(read_fields)

    # ....................... #

    def aggregatable_fields(self) -> frozenset[str]:
        """Field names a governed caller may group by / aggregate (allow-set, or all read fields)."""

        read_fields = self._read_query_fields()

        if self.query_policy is None:
            return read_fields

        return self.query_policy.resolve_aggregatable(read_fields)

    # ....................... #

    def require_hard_delete(self) -> None:
        """Refuse a hard delete this spec does not allow.

        :raises CoreException: ``configuration`` (``hard_delete_forbidden``) when
            :attr:`hard_delete` is ``False``.
        """

        if self.hard_delete:
            return

        raise exc.configuration(
            f"Document {self.name!r} declares hard_delete=False, so its rows cannot be erased.",
            code="hard_delete_forbidden",
            details={"spec": str(self.name)},
        )

    # ....................... #

    def require_set_based_upsert(self, updates: Iterable[type[BaseModel]] | None = None) -> None:
        """Refuse a set-based ``upsert_many`` that would not write what the domain path writes.

        A set-based upsert reads no stored row: it inserts each create payload's domain and
        writes each update as its DTO encodes it, only where that changes the stored row or
        names a searchable field. So it is refused when an update needs the stored row or the
        domain model: revision history, materialized fields, per-owner write serialization,
        randomized field encryption (every write looks like a change), a domain with update
        validators, invariants, domain events, model serializers, or validators, constraints or
        serializers of its own on any field (an update revalidates the whole model, so one may
        refuse or rewrite a value, and the domain path writes what the model dumps), and an
        update field the domain does not hold plainly (absent, frozen, a model or mapping the
        update merges into the stored one, or a default derived from the other fields).

        :param updates: The update DTO types the upsert writes (a mirrored item's is its create
            payload's); the update command when omitted.
        :raises CoreException: ``configuration`` (``set_based_upsert_unsupported``) naming
            what rules it out.
        """

        key = None if updates is None else frozenset(updates)
        reasons = self._set_based_refusals.get(key)

        if reasons is None:
            reasons = self._set_based_refusals[key] = self.__set_based_reasons(key)

        if not reasons:
            return

        raise exc.configuration(
            f"Document {self.name!r} cannot upsert set-based: {', '.join(reasons)} need the "
            "domain path; call upsert_many without set_based.",
            code="set_based_upsert_unsupported",
            details={"spec": str(self.name), "reasons": list(reasons)},
        )

    @functools.cached_property
    def _set_based_refusals(self) -> dict[frozenset[type[BaseModel]] | None, tuple[str, ...]]:
        """What rules a set-based upsert out, per set of update types asked about so far: it
        reads only the frozen spec and the types, so each set is worked out once."""

        return {}

    def __set_based_reasons(self, updates: frozenset[type[BaseModel]] | None) -> tuple[str, ...]:
        reasons: list[str] = []

        if self.history_enabled:
            reasons.append("revision history")

        if self.materialized:
            reasons.append("materialized fields")

        if any(isinstance(g, SerializedBy) for g in self.guarantees):
            reasons.append("per-owner write serialization")

        if self.encryption is not None and self.encryption.encrypted:
            reasons.append("randomized field encryption")

        if self.write is not None:
            domain = self.write["domain"]

            if domain._update_validators_:  # pyright: ignore[reportPrivateUsage]
                reasons.append("update validators")

            if domain._invariants_:  # pyright: ignore[reportPrivateUsage]
                reasons.append("invariants")

            if issubclass(domain, AggregateRoot):
                reasons.append("domain events")

            if _own_decorators(domain, "model_validators"):
                reasons.append("model validators")

            if any(
                d.info.when_used in _PYTHON_MODE_USES
                for d in _own_decorators(domain, "model_serializers")
            ):
                reasons.append("model serializers")

            update_cmd = self.write.get("update_cmd")

            if updates is None:
                updates = frozenset() if update_cmd is None else frozenset({update_cmd})

            written = list(updates)

            if written:
                # Any one: an update revalidates the whole model, and a validator may rewrite
                # a field the update leaves alone from one it changes.
                validated = sorted(_validated_fields(domain))
                # Likewise a serializer: the domain path diffs serialized dumps, and one may
                # read a field the update changes.
                serialized = sorted(_serialized_fields(domain))
                replaced = replace_on_update_fields(domain)
                merged = sorted(
                    {
                        name
                        for dto in written
                        for name, dto_field in dto.model_fields.items()
                        if (field := domain.model_fields.get(name)) is None
                        or field.frozen
                        # A field the domain replaces is written whole on either path.
                        or (_merged(field.annotation) and name not in replaced)
                        # A nulled field takes its default, here one read off the stored row.
                        or field.default_factory_takes_validated_data
                        # The DTO validates the value; a narrower domain type (a ``Literal``
                        # for a ``str``) would refuse what the DTO admits.
                        or _without_none(field.annotation) != _without_none(dto_field.annotation)
                    }
                )

                if validated:
                    reasons.append(f"fields the domain validates ({', '.join(validated)})")

                if serialized:
                    reasons.append(f"fields the domain serializes ({', '.join(serialized)})")

                if merged:
                    reasons.append(
                        f"update fields the domain derives, merges or refuses ({', '.join(merged)})"
                    )

        return tuple(reasons)

    # ....................... #

    def supports_update(self) -> bool:
        """Return ``True`` when the update command exposes writable fields."""

        if self.write is None:
            return False

        if "update_cmd" not in self.write:
            return False

        return bool(
            stored_field_names_for(
                self.write["update_cmd"],
                include_computed=False,
            )
        )


# ....................... #


def validate_query_parameters(
    spec: DocumentSpec[Any, Any, Any, Any], params: BaseModel
) -> BaseModel:
    """Validate bound query *params* against the spec's :attr:`~DocumentSpec.query_params` contract.

    Raises if the spec declares no parameter contract (nothing to bind) or *params* is not exactly
    the declared model class — a subclass is rejected, since its extra fields would bind as
    undeclared session settings. Returns the validated model. Used by every backend's
    ``with_parameters`` so the contract check is uniform.
    """

    if spec.query_params is None:
        raise exc.configuration(
            f"Document {spec.name!r} declares no query_params; with_parameters is not applicable.",
            code="query_parameters_undeclared",
        )

    if type(params) is not spec.query_params:
        raise exc.precondition(
            f"Document {spec.name!r}: query parameters must be a "
            f"{spec.query_params.__name__} instance, got {type(params).__name__}.",
            code="query_parameters_type_mismatch",
        )

    return params
